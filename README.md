# StreamFlow

Transactional change-feed and UI delta-sync from SQL Server 2012+ to WinForms/WPF (`net462`) and zero-dependency
TypeScript. No message broker required.

StreamFlow pushes row-level changes (`upsert`, `patch`, `delete`, `signal`, `resync`) from an ASP.NET Core host to
desktop and browser clients over Server-Sent Events. Each change is serialized once and shared byte-for-byte across all
subscribers. Clients resume from an `epoch:seq` cursor after a disconnect and coalesce bursts into one UI redraw per
flush window.

- **Transactional:** events are appended inside your business transaction and tailed gap-free with
  `MIN_ACTIVE_ROWVERSION()`.
- **Legacy-ready:** the .NET client targets `net462`, `netstandard2.0`, and `net8.0` with zero third-party dependencies.
- **UI-first:** keyed coalescing, monotonic version guards, delete tombstones, and self-echo suppression are built in.
- **Plain HTTP:** one `GET` stream plus two small `POST` endpoints; works behind standard reverse proxies.

## Packages

| Package | Target frameworks | Purpose |
| --- | --- | --- |
| `StreamFlow.Abstractions` | `netstandard2.0`, `net8.0`, `net9.0` | Wire envelope, `StreamCursor`, constants, and extension seams. |
| `StreamFlow.Server` | `net8.0`, `net9.0` | In-process SSE broker: shared-byte fanout, ring-buffer replay, ticket auth, dynamic subscriptions. |
| `StreamFlow.Backplane.SqlServer` | `net8.0`, `net9.0` | SQL Server 2012+ multi-node backplane with gap-free `rowversion` tailing. |
| `StreamFlow.Client` | `net462`, `netstandard2.0`, `net8.0` | SSE client with `net462` hardening, cursor resume, watchdog, and `StreamCoalescingBuffer`. |
| `StreamFlow.Client.WinForms` | `net462`, `net8.0-windows` | Marshals coalesced batches to the UI thread inside one `BeginUpdate`/`EndUpdate` pair. |
| `StreamFlow.Client.Wpf` | `net462`, `net8.0-windows` | Marshals coalesced batches to a WPF `Dispatcher`. |
| `@kzxl/stream-flow` (npm) | ES2022+, Node.js >= 22.18, browsers | Zero-dependency TypeScript client (`fetch` or `EventSource`) and `StreamCoalescer`. |

## Quickstart

### ASP.NET Core server

```csharp
using System.Text.Json;
using StreamFlow.Abstractions;
using StreamFlow.Server;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddAuthentication().AddJwtBearer();
builder.Services.AddAuthorization();

// Optional: register a custom ITopicAuthorizer before AddStreamFlow(); existing registrations are preserved.
builder.Services.AddStreamFlow(options =>
{
    options.RingBufferCapacity = 1024;               // frames retained per topic for replay
    options.SessionQueueCapacity = 256;              // per-connection queue before resync
    options.HeartbeatInterval = TimeSpan.FromSeconds(15);
    options.TicketTtl = TimeSpan.FromSeconds(30);
});

var app = builder.Build();
app.UseAuthentication();
app.UseAuthorization();

// POST /rt/ticket, GET /rt/stream, POST /rt/sessions/{connId}/subs
app.MapStreamFlow();

app.MapPut("/orders/{id}", async (string id, OrderDto dto, HttpRequest request, IStreamPublisher publisher) =>
{
    // ... persist the order ...
    string? origin = request.Headers[StreamFrameConstants.OriginHeader];
    await publisher.PublishAsync(new StreamPublishRequest(
        topic: "orders",
        op: StreamOp.Upsert,
        key: id,
        version: dto.Version,
        origin: origin,
        payloadJson: JsonSerializer.Serialize(dto)));
    return Results.NoContent();
});

app.Run();

public sealed record OrderDto(string Id, string Customer, decimal Total, long Version);
```

### SQL Server backplane (multi-node, transactional)

```csharp
using Microsoft.Data.SqlClient;
using StreamFlow.Abstractions;
using StreamFlow.Backplane.SqlServer;

// Also calls AddStreamFlow() (idempotent) and registers a hosted poller.
builder.Services.AddStreamFlowSqlServerBackplane(options =>
{
    options.ConnectionString = builder.Configuration.GetConnectionString("StreamFlow")!;
    options.Schema = "dbo";
    options.TableName = "StreamFlowEvents";
    options.AutoCreateSchema = true;
});

app.MapPost("/orders/{id}/ship", async (string id, ISqlStreamEventStore events, IConfiguration config) =>
{
    await using var connection = new SqlConnection(config.GetConnectionString("Erp"));
    await connection.OpenAsync();
    await using var transaction = await connection.BeginTransactionAsync();

    // ... UPDATE dbo.Orders ... using the same connection and transaction ...

    await events.AppendAsync(connection, transaction, new StreamPublishRequest(
        "orders", StreamOp.Patch, key: id, version: 18, payloadJson: "{\"status\":\"Shipped\"}"));

    await transaction.CommitAsync();
    events.NotifyPublished(); // wake the local poller immediately
    return Results.NoContent();
});
```

With the backplane, publish through `ISqlStreamEventStore` or `IStreamBackplane`. `IStreamPublisher` publishes only to
the local node.

### .NET client (`net462` / `net8.0`)

```csharp
using StreamFlow.Abstractions;
using StreamFlow.Client;

var client = new SseStreamClient(new StreamClientOptions
{
    BaseUri = new Uri("https://stream.example.com/"),
    AccessTokenProvider = ct => tokenCache.GetAccessTokenAsync(ct), // Func<CancellationToken, Task<string?>>
});

var buffer = new StreamCoalescingBuffer(new StreamCoalescingOptions
{
    FlushInterval = TimeSpan.FromMilliseconds(100),
});

client.OnEnvelope = envelope => buffer.Enqueue(envelope);
client.OnError = ex => log.Warn(ex);

await client.ConnectAsync();
IReadOnlyList<TopicSubscribeResult> results = await client.SubscribeAsync(new[] { "orders", "stock" });

// Self-echo suppression: record the id and send it as X-StreamFlow-Origin with your own mutation request.
string mutationId = Guid.NewGuid().ToString("N");
buffer.RecordLocalMutation(mutationId);
```

### WinForms adapter

```csharp
using StreamFlow.Client;
using StreamFlow.Client.WinForms;

// Inside a Form: detaches automatically on FormClosed / Disposed.
var adapter = new WinFormsStreamAdapter(
    this,
    new BindingSourceBatchTarget(ordersBindingSource),
    buffer,
    batch =>
    {
        foreach (StreamEnvelope upsert in batch.Upserts) { /* update row by upsert.Key */ }
        foreach (StreamEnvelope delete in batch.Deletes) { /* remove row by delete.Key */ }
        foreach (string topic in batch.ResyncTopics) { /* reload snapshot for topic */ }
    });
```

`ControlLayoutBatchTarget` (`SuspendLayout`/`ResumeLayout`) and `DelegateBatchUpdateTarget` (for example, grid
`BeginUpdate`/`EndUpdate`) are also provided.

### WPF adapter

```csharp
using StreamFlow.Client;
using StreamFlow.Client.Wpf;

// Inside a Window or UserControl: disposes automatically on Unloaded.
var adapter = new WpfStreamAdapter(this, buffer, batch =>
{
    foreach (StreamEnvelope upsert in batch.Upserts) { /* update the bound ObservableCollection */ }
});
```

### TypeScript client

```ts
import { StreamCoalescer, StreamFlowClient } from "@kzxl/stream-flow";

const coalescer = new StreamCoalescer({
  flushIntervalMs: 100,
  onFlush: (batch) => render(batch.envelopes, batch.resync),
});

const client = new StreamFlowClient({
  baseUrl: "https://stream.example.com",
  topics: ["orders"],
  headers: async () => ({ authorization: `Bearer ${await getAccessToken()}` }),
  // transport: "eventsource", ticket: true,  // browser EventSource with a single-use ticket
  onEnvelope: (envelope) => coalescer.enqueue(envelope),
  onResyncRequired: (topic) => reloadSnapshot(topic),
});

await client.connect();
await client.subscribe(["stock"]);
```

## `net462` hardening

`SseStreamClient` applies six defenses required for long-lived streams on .NET Framework 4.6.2:

| # | Defense | Failure it prevents |
| --- | --- | --- |
| 1 | ORs `SecurityProtocolType.Tls12` into `ServicePointManager.SecurityProtocol`, preserving existing flags. | TLS handshake failures against modern endpoints on default `net462` settings. |
| 2 | Raises `ServicePoint.ConnectionLimit` for the base URI to at least `MinConnectionLimit` (default 16), never lowering it. | The default limit of 2 connections per host, where one open stream starves subscription and business requests. |
| 3 | Sets `HttpClient.Timeout` to `Timeout.InfiniteTimeSpan`. | The default 100-second timeout terminating healthy streams. |
| 4 | Sends the stream request with `HttpCompletionOption.ResponseHeadersRead` and a bounded header wait. | Buffering an infinite response body, or hanging forever before headers arrive. |
| 5 | Runs a watchdog that disposes the response stream after 2.5 x `heartbeatMs` of silence (`Net462HttpHardening.ComputeWatchdogTimeout`). | Half-open sockets: `NetworkStream.ReadAsync` ignores `CancellationToken` on `net462`. |
| 6 | Uses `ConfigureAwait(false)` throughout and raises callbacks on thread-pool threads; UI marshaling is done only by the adapters. | Deadlocks and UI-thread stalls caused by a captured WinForms/WPF `SynchronizationContext`. |

The bearer token is always sent in the `Authorization` header, never in the query string. The client parses JSON with a
built-in minimal reader, so no `System.Text.Json` or binding redirects are required on `net462`.
`SseStreamClient.Hardening` reports what was changed.

## Architecture

```text
 Business transaction ──► StreamFlowEvents (SQL Server, rowversion)
                                │  tail: RowVer > @last AND RowVer < MIN_ACTIVE_ROWVERSION()
                                ▼
 Node A / Node B ──► StreamBroker ──► TopicRingBuffer (epoch:seq, serialized once)
                                │  shared byte[] fanout
                                ▼
              GET /rt/stream (SSE) ──► SseStreamClient / StreamFlowClient
                                              │
                                              ▼
                         StreamCoalescingBuffer / StreamCoalescer (100 ms)
                                              │
                                              ▼
                        WinForms / WPF adapter / browser render (one redraw per batch)
```

### What StreamFlow replaces

- Timer-based polling of `SELECT ... WHERE ModifiedAt > @x` from every desktop client.
- Hand-rolled SignalR hubs used only to broadcast "row changed" notifications in line-of-business applications.
- External brokers (RabbitMQ, Kafka, Redis) introduced solely to fan out UI refresh events from a SQL Server database.

### What StreamFlow intentionally leaves to other tools

- **Bidirectional RPC, chat, and presence:** use SignalR or WebSockets. StreamFlow is server-to-client only; mutations go
  through your normal HTTP API.
- **Real-time game netcode and media:** use UDP-based protocols. SSE over TCP is not designed for sub-frame latency or
  lossy state replication.
- **Durable business messaging:** use a message queue or outbox processor. StreamFlow retention is bounded by the ring
  buffer (1024 frames per topic per node) and the SQL retention window; older gaps are resolved by `resync`.
- **Per-subscriber field filtering:** authorization is per topic. Model sensitive projections as separate topics.
- **Cross-node cursor continuity:** epochs are node-local. Without session affinity, a reconnect to a different node
  triggers `resync` rather than replay.

See [docs/PROTOCOL.md](docs/PROTOCOL.md) for the complete wire protocol, replay rules, coalescing invariants, SQL tailing
semantics, and reverse-proxy requirements.

## Benchmarks

A dependency-free benchmark harness (warmup, `Stopwatch`, `GC.GetTotalAllocatedBytes(precise: true)`,
`GC.CollectionCount`) is included:

```bash
dotnet run -c Release --project benchmarks/StreamFlow.Benchmarks
```

It measures:

1. Shared-byte SSE fanout through `StreamBroker` (1 -> 100 and 1 -> 500 subscribers, 2,000 events) against a naive
   per-subscriber `JsonSerializer.SerializeToUtf8Bytes` baseline.
2. UI redraw reduction of `StreamCoalescingBuffer` (10,000 updates across 50 keys).
3. `TopicRingBuffer` replay throughput (1024-slot ring, 10,000 lookups).

Measured on `.NET 9.0.23 (X64)`, Windows 10 (`10.0.19045`), 12 logical CPUs (`Server GC: False`, `v0.1.1` CoW flat-array fanout):

| Scenario | Subs | Events | Frames | Elapsed ms | Events/s | Frames/s | Alloc MB | Alloc B/frame | Gen0 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `StreamBroker` shared-byte | 100 | 2,000 | 200,000 | 21.60 | 92,589 | 9,258,873 | 1.14 | 6.0 | 0 |
| Naive per-subscriber JSON | 100 | 2,000 | 200,000 | 430.60 | 4,645 | 464,470 | 207.80 | 1,089.4 | 34 |
| `StreamBroker` shared-byte | 500 | 2,000 | 1,000,000 | 104.39 | 19,158 | 9,579,040 | 1.96 | 2.1 | 0 |
| Naive per-subscriber JSON | 500 | 2,000 | 1,000,000 | 921.82 | 2,170 | 1,084,815 | 1,038.30 | 1,088.7 | 173 |

- **100 subscribers:** **19.93×** faster, **182.55×** less allocation (`0` Gen0 GCs vs `34`).
- **500 subscribers:** **8.83×** faster, **529.14×** less allocation (`1.96 MB` vs `1,038.30 MB`, `0` Gen0 GCs vs `173`).

| UI Coalescing (10,000 updates, 50 keys) | Batches | Rows applied | Compacted | Stale drops | Echo drops | Redraw reduction | Row reduction | Updates/s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Every 100 updates | 100 | 5,000 | 4,857 | 103 | 40 | 99.00% | 50.00% | 1,426,656 |
| Single burst | 1 | 50 | 9,807 | 103 | 40 | 99.99% | 99.50% | 1,538,225 |

| `TopicRingBuffer` replay (1,024-slot ring, 10,000 lookups) | Frames/lookup | Elapsed ms | Replays/s | Frames/s | Alloc B/replay | Gen0 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Replay 50 missed frames | 50 | 13.14 | 761,116 | 38,055,805 | 472.1 | 0 |
| Replay 1,024 missed frames (full ring) | 1,024 | 162.85 | 61,406 | 62,879,796 | 8,264.1 | 13 |
| Evicted gap (`RequireResync`) | 0 | 0.69 | 14,549,687 | 0 | 48.1 | 0 |

## Live Demo & Visual Proof

Two runnable sample apps demonstrate StreamFlow end-to-end across **ASP.NET Core 9.0**, **Browser (zero-dependency SSE + coalescing)**, and **real `.NET Framework 4.6.2` WinForms**:

```bash
# Terminal 1 — Start the ASP.NET Core SSE server & web dashboard (http://127.0.0.1:5188)
dotnet run -c Release --project samples/StreamFlow.Demo.Server -- --urls http://127.0.0.1:5188

# Terminal 2 — Run the .NET Framework 4.6.2 WinForms live client
samples\StreamFlow.Demo.WinForms\bin\Release\net462\StreamFlow.Demo.WinForms.exe --server http://127.0.0.1:5188
```

### 1. WinForms (`.NET Framework 4.6.2`) — 2,000-event burst coalesced into 3 UI redraws (`99.9%` saved)

All 20 intentionally stale older-version events were dropped by the monotonic `ver` guard, zero external NuGet dependencies required on `net462`.

![StreamFlow WinForms net462 live burst demo](docs/images/winforms-net462-burst.png)

### 2. WinForms (`.NET Framework 4.6.2`) — Offline gap replay (`50/50`) & epoch reset resync

Client disconnects at `ba7080786899:2000`, server publishes 50 events while offline, client reconnects with its tracked cursor and recovers all **50/50** missed events. Resetting the topic epoch (`3e2384e4d2bb:0`) triggers an automatic `resync` snapshot reload.

![StreamFlow WinForms net462 gap replay and epoch resync demo](docs/images/winforms-net462-replay-resync.png)

### 3. Web Dashboard — Real SSE + ticket auth + shared-byte fanout telemetry

Zero-dependency browser dashboard (`100 ms` coalescing window) connected via single-use ticket auth: `2,000` raw events compacted into **`2` UI batches (`99.90%` redraw saved)**, `20` stale events dropped, and `684.9 KB` serialized once for `685.0 KB` written.

![StreamFlow Web Dashboard live demo](docs/images/web-dashboard-live.png)

## Building

```bash
dotnet build StreamFlow.slnx -c Release
dotnet test StreamFlow.slnx -c Release

cd ts/stream-flow
npm test
```

## License

[MIT](LICENSE)
