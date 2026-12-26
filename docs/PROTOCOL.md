# StreamFlow Wire Protocol (v0.1)

This document specifies the HTTP and Server-Sent Events (SSE) protocol implemented by `StreamFlow.Server`
and consumed by `StreamFlow.Client` (.NET) and `@kzxl/stream-flow` (TypeScript).

The key words MUST, MUST NOT, SHOULD, and MAY are used as defined in RFC 2119.

## 1. Endpoints

All routes are relative to the route prefix (`StreamFlowServerOptions.RoutePrefix`, default `/rt`).
`MapStreamFlow()` returns the `RouteGroupBuilder`, so CORS, rate limiting, and authorization conventions can be applied to the group.

| Method | Route | Purpose | Success response |
| --- | --- | --- | --- |
| `POST` | `/rt/ticket` | Issue a single-use stream ticket for browser `EventSource` clients. | `200` `application/json` |
| `GET` | `/rt/stream` | Open the SSE stream (one session per connection). | `200` `text/event-stream; charset=utf-8` |
| `POST` | `/rt/sessions/{connId}/subs` | Add or remove topic subscriptions on a live session. | `200` `application/json` |

### 1.1 `POST /rt/ticket`

- Requires an authenticated caller (or `AllowAnonymous = true`); otherwise `401`.
- Request body is ignored.
- Response (`Cache-Control: no-store`):

```json
{ "ticket": "<43-char base64url, 256-bit CSPRNG>", "expiresAtUtc": "2026-01-01T00:00:30+00:00" }
```

### 1.2 `GET /rt/stream`

Query parameters:

| Parameter | Format | Notes |
| --- | --- | --- |
| `topics` | Comma-separated topic names (URL-encoded). May repeat. | Duplicates are ignored. |
| `cursors` | Comma-separated `topic\|epoch\|seq` (or `topic:epoch:seq`) entries, each URL-encoded. May repeat. | A cursor implicitly adds its topic. A malformed entry yields `400`. |
| `ticket` | Ticket from `POST /rt/ticket`. | When present, it is the only credential evaluated (see section 2). |

Rules:

- At most 256 topics (`MaxTopicsPerRequest`) per request; more yields `400`.
- Topics MUST be non-empty and at most 200 characters (`StreamBroker.MaxTopicLength`).
- `Last-Event-ID` is honored only when exactly one topic is requested and no explicit cursor is given for it.
  With several topics the header is ambiguous and is ignored; clients MUST use `cursors` instead.
- The server writes the `connected` frame first, then applies the initial subscriptions, then streams frames.
- Unauthorized topics in the initial query are silently skipped; use `POST /subs` to obtain per-topic results.

### 1.3 `POST /rt/sessions/{connId}/subs`

Request body (`add` entries may be strings or objects; property names are case-insensitive):

```json
{
  "add": [
    "orders",
    { "topic": "stock", "sinceEpoch": "3f2a9c1b7d4e", "sinceSeq": 1287 }
  ],
  "remove": ["prices"]
}
```

- `remove` is applied before `add`.
- `add` + `remove` MUST NOT exceed 256 entries; `sinceSeq` MUST be a non-negative integer (number or numeric string).
- Response (`Cache-Control: no-store`):

```json
{
  "results": [
    { "topic": "orders", "epoch": "3f2a9c1b7d4e", "seq": 1290, "allowed": true, "denyReason": null, "replayed": false, "resyncRequired": false },
    { "topic": "stock",  "epoch": "3f2a9c1b7d4e", "seq": 1290, "allowed": true, "denyReason": null, "replayed": true,  "resyncRequired": false }
  ]
}
```

`denyReason` is `"invalid_topic"` or `"forbidden"` when `allowed` is `false`.

| Status | Meaning |
| --- | --- |
| `200` | Processed; inspect per-topic `results`. |
| `400` | Malformed JSON or invalid body shape. |
| `401` | Caller is not authenticated. |
| `403` | `connId` exists but belongs to a different principal. |
| `404` | `connId` is unknown or the session has closed. |

## 2. Authentication

| Client | Credential on `GET /stream` | Credential on `POST /ticket`, `POST /subs` |
| --- | --- | --- |
| Desktop (.NET `SseStreamClient`) | `Authorization: Bearer <token>` header | `Authorization: Bearer <token>` header |
| Browser `fetch` transport (TypeScript) | Headers from `headers` option | Headers from `headers` option |
| Browser `EventSource` | `?ticket=<single-use ticket>` | Cookie or header credentials accepted by the host |

Invariants:

- Access tokens (JWT or otherwise) MUST NOT appear in a query string. The only query-string credential is the opaque ticket.
- A ticket is single-use and expires after `TicketTtl` (default 30 seconds). Redemption is atomic (`TryRemove`);
  a reused, unknown, expired, repeated (`ticket=a&ticket=b`), or oversized (> 128 chars) ticket yields `401`.
- When `ticket` is present, header authentication is not consulted.
- The principal is resolved from the first non-empty claim among `NameIdentifier`, `sub`, `oid`,
  `http://schemas.microsoft.com/identity/claims/objectidentifier`, `client_id`, `azp`, `appid`, then `Identity.Name`.
  An authenticated principal without any identifier is rejected with `401`; it is never collapsed to `anonymous`.
- **`connId` ownership:** a `connId` is an unguessable 128-bit GUID, but it is not a credential.
  Every `POST /subs` re-authenticates the caller and compares the caller's user id with the session owner (ordinal).
  A mismatch yields `403`.
- Topic authorization is evaluated per topic by `ITopicAuthorizer.CanSubscribeAsync`. Field-level filtering is
  intentionally out of scope because it would break shared-byte fanout (section 3.3).

## 3. SSE Frame Format

All frames are UTF-8, LF-terminated, and end with an empty line (`\n\n`). The `data:` value is always a single line:
payload JSON containing CR/LF is re-emitted in compact form, and invalid payload JSON is emitted as a JSON string.

### 3.1 Frame types

| SSE event | `id:` line | Description |
| --- | --- | --- |
| `connected` | none | Handshake: `{"connId":"<32 hex>","heartbeatMs":15000}`. Always the first frame. |
| `signal` | `epoch:seq` | Invalidation without entity payload (`StreamOp.Signal`). |
| `upsert` | `epoch:seq` | Full entity insert or replacement for `key`. |
| `patch` | `epoch:seq` | Partial entity delta for `key`. |
| `delete` | `epoch:seq` | Deletion tombstone for `key`. |
| `resync` | `epoch:seq` (current topic cursor) | The client MUST reload the topic snapshot. Not stored in the ring buffer. |
| `:ping` | n/a | SSE comment heartbeat, emitted every `HeartbeatInterval` (default 15 s). |

### 3.2 Envelope

```text
id: 3f2a9c1b7d4e:1291
event: upsert
data: {"topic":"orders","epoch":"3f2a9c1b7d4e","seq":1291,"op":"upsert","key":"order-42","ver":17,"origin":"m-7f3a","ts":"2026-01-01T00:00:00+00:00","payload":{"id":42,"qty":5}}

```

| Field | Type | Presence | Meaning |
| --- | --- | --- | --- |
| `topic` | string | always | Topic name. |
| `epoch` | string | always | Ring-buffer instance identifier (1-64 chars of `[A-Za-z0-9_-]`; random 12 hex by default). |
| `seq` | integer | always | Monotonic sequence within `epoch`, starting at 1. |
| `op` | string | always | `signal`, `upsert`, `patch`, `delete`, or `resync`. |
| `key` | string | when set | Entity key. |
| `ver` | integer | always | Entity version supplied by the publisher (`0` = unversioned). |
| `origin` | string | when set | Publisher-supplied mutation id used for echo suppression. |
| `ts` | ISO 8601 string | always | Event timestamp (UTC). |
| `payload` | JSON value | when set | Entity body or delta. |

### 3.3 Shared-byte fanout

Each published event is serialized exactly once into an immutable `byte[]` (`SerializedStreamFrame.SseBytes`).
The same array instance is enqueued to every subscribed session and is reused for ring-buffer replay.
Consequently, frames MUST NOT carry per-subscriber data.

### 3.4 Slow consumers

Each session has a bounded queue (`SessionQueueCapacity`, default 256 frames). Publishing never blocks.
When the queue is full the session is marked overflowed, the server writes one `resync` frame per subscribed topic,
and closes the stream. The client reconnects and reloads the affected snapshots.

## 4. `epoch:seq` Replay Rules

The server keeps one `TopicRingBuffer` per topic (`RingBufferCapacity`, default 1024 frames).
Given a client cursor `(clientEpoch, clientSeq)` and the topic cursor `(epoch, seq)` with oldest retained `oldestSeq`:

| Condition | Result |
| --- | --- |
| `clientEpoch != epoch` | `resync` |
| `clientSeq == seq` | Up to date; nothing sent. |
| `clientSeq > seq` or `clientSeq < 0` | `resync` |
| `oldestSeq <= clientSeq + 1` | Replay frames `clientSeq + 1 .. seq` in order. |
| Gap evicted (`oldestSeq > clientSeq + 1`) | `resync` |
| Gap larger than the session's free queue capacity | `resync` |

Guarantees:

- Replay and live registration run under the same per-topic gate as publishing, so a subscriber never misses
  or duplicates a frame between its replay and its first live frame.
- All subscribers observe a topic's frames in ascending `seq` order.
- The epoch changes whenever the ring buffer is recreated: process restart, `StreamBroker.ResetTopicEpoch`, or
  connecting to a different node. Epochs are node-local; behind a load balancer without session affinity, a reconnect
  to another node results in `resync`, never in silently wrong data.
- Clients MUST track the latest `(epoch, seq)` per topic from frame payloads and `POST /subs` results, and send it on
  reconnect via `cursors` or `add[].sinceEpoch` / `add[].sinceSeq`.

**Resync fallback:** on `resync` (frame or `resyncRequired: true`), the client MUST discard local state for the topic,
reload a snapshot through the application's own query API, and adopt the cursor carried by the `resync` frame or result.
To avoid losing changes that commit during the snapshot query, the application SHOULD subscribe (or keep the stream open)
before loading the snapshot and apply buffered deltas with the `ver` guard (section 5).

## 5. Client Coalescing Invariants

`StreamCoalescingBuffer` (.NET) and `StreamCoalescer` (TypeScript) batch envelopes for UI rendering
(default flush interval 100 ms). Both enforce the following per `(topic, key)`:

1. **Last writer wins:** within a flush window only the latest accepted envelope per key is emitted.
2. **Monotonic `ver`:** when `ver > 0`, an `upsert` or `patch` with `ver <= lastKnownVer` is dropped as stale.
   The .NET buffer accepts a `delete` with `ver == lastKnownVer`. Publishers SHOULD supply a strictly increasing
   version per entity (for example, a SQL `rowversion` cast to `bigint` or a business version column).
3. **Delete tombstones:** a `delete` records a tombstone for `TombstoneTtl` (default 45 s). While it is live, an
   `upsert` or `patch` for the same key with `ver <= tombstoneVer` or without a version is dropped, preventing
   resurrection by late or replayed frames.
4. **Echo suppression:** a client that issues a mutation records its `origin` id (`RecordLocalMutation` /
   `recordLocalMutation`) and sends the same id to the server, which publishes it as `StreamPublishRequest.Origin`.
   Envelopes carrying a recorded origin are dropped for `EchoSuppressionTtl` (default 60 s).
   `StreamFrameConstants.OriginHeader` (`X-StreamFlow-Origin`) is the reserved header name for transporting the id
   to application endpoints.
5. **Signals and resyncs:** `signal` and `resync` are not keyed. The .NET buffer emits every signal in arrival order and
   distinct resync topics; the TypeScript coalescer emits distinct signal and resync topics and discards pending keyed
   envelopes of a topic that receives `resync`.
6. **Patch merging:** the TypeScript coalescer shallow-merges consecutive object `patch` payloads for the same key; the
   .NET buffer keeps only the latest patch envelope.

## 6. SQL Server 2012+ Gap-Free Tailing

`StreamFlow.Backplane.SqlServer` provides a durable, multi-node backplane without an external broker.

Event table (created by `SqlStreamSchema.GetCreateTableSql` or `AutoCreateSchema = true`):

```sql
CREATE TABLE [dbo].[StreamFlowEvents]
(
    EventId BIGINT IDENTITY(1,1) NOT NULL PRIMARY KEY CLUSTERED,
    RowVer ROWVERSION NOT NULL,
    Topic NVARCHAR(200) NOT NULL,
    Op TINYINT NOT NULL,
    EntityKey NVARCHAR(200) NULL,
    Version BIGINT NOT NULL,
    Origin NVARCHAR(128) NULL,
    PayloadJson NVARCHAR(MAX) NULL,
    CreatedAtUtc DATETIME2(3) NOT NULL
);
CREATE NONCLUSTERED INDEX [IX_StreamFlowEvents_RowVer] ON [dbo].[StreamFlowEvents] (RowVer);
```

Read query executed by every node:

```sql
SELECT TOP (@BatchSize) EventId, RowVer, Topic, Op, EntityKey, Version, Origin, PayloadJson, CreatedAtUtc
FROM [dbo].[StreamFlowEvents]
WHERE RowVer > @LastRowVer AND RowVer < MIN_ACTIVE_ROWVERSION()
ORDER BY RowVer ASC;
```

Rules:

- `rowversion` values are assigned at write time, not at commit time, so a lower `RowVer` can commit after a higher one.
  `MIN_ACTIVE_ROWVERSION()` returns the lowest `rowversion` still held by an open transaction; reading strictly below it
  guarantees that no row with a lower `RowVer` can appear later. The tail is therefore gap-free and totally ordered.
- Producers SHOULD append events with `ISqlStreamEventStore.AppendAsync(connection, transaction, request)` inside the
  business transaction (transactional outbox semantics: the event exists if and only if the business change committed),
  then call `NotifyPublished()` after commit to wake the local poller immediately.
- Each node starts from the current safe watermark (`MAX(RowVer)` below `MIN_ACTIVE_ROWVERSION()`); it does not replay
  history older than its start. Clients recover older gaps through `resync`.
- Rows are delivered to the local `StreamBroker` in strict `RowVer` order, including rows written by the same node, so
  all nodes observe the identical order. Duplicate reads are discarded by the in-memory watermark (at-least-once read,
  exactly-once delivery per node lifetime).
- Polling falls back to `PollInterval` (default 250 ms) when no local wake-up arrives. Rows older than
  `RetentionMinutes` (default 1440) are pruned in batches.
- A long-running open transaction holds back `MIN_ACTIVE_ROWVERSION()` and therefore delays delivery for all topics
  until it ends. Keep producing transactions short.

## 7. Reverse-Proxy and Hosting Requirements

The server sets the following on `GET /stream`:

| Setting | Value | Reason |
| --- | --- | --- |
| `Content-Type` | `text/event-stream; charset=utf-8` | SSE media type. |
| `Cache-Control` | `no-cache, no-transform` | Prevents caching and proxy transformation (compression, minification). |
| `X-Accel-Buffering` | `no` | Disables nginx response buffering. |
| `IHttpResponseBodyFeature.DisableBuffering()` | invoked | Disables server-side response buffering (IIS / ASP.NET Core Module). |

Operator checklist:

- Exclude `text/event-stream` from response compression (`ResponseCompressionOptions.MimeTypes`, IIS dynamic compression,
  CDN compression). Compression buffers output and delays frames until a buffer fills.
- Set proxy read/idle timeouts above the heartbeat interval (for example, nginx `proxy_read_timeout 60s;`,
  `proxy_buffering off;`; Azure Application Gateway / AWS ALB idle timeout > 15 s).
- Use HTTP/2 or HTTP/3 for browsers where possible; HTTP/1.1 browsers are limited to about six connections per origin.
- Clients SHOULD treat silence longer than 2.5 x `heartbeatMs` as a dead connection (both shipped clients do).

## 8. v0.2 Extension Seams

The following contracts in `StreamFlow.Abstractions` are stable extension points. v0.1 ships one implementation of each.

| Seam | v0.1 implementation | Intended v0.2+ implementations |
| --- | --- | --- |
| `IStreamTransport` (`Name`, `WriteFrameAsync`) | `StreamSession` (`"sse"`) | WebSocket, WebTransport / HTTP/3 |
| `IStreamSerializer` (`ContentType`, `SerializeSseFrame`, `DeserializeEnvelope`) | `SseFrameSerializer` (UTF-8 JSON) | MessagePack or other binary encodings |
| `IStreamBackplane` (`PublishAsync`, `StartAsync`, `StopAsync`) | `SqlServerStreamBackplane` | Redis Streams, NATS JetStream |

Compatibility rules for extensions:

- Envelope semantics (`topic`, `epoch`, `seq`, `op`, `key`, `ver`, `origin`, `ts`, `payload`) and the replay rules in
  section 4 MUST be preserved by every transport and serializer.
- A serializer MUST produce one immutable byte sequence per event that is valid for every subscriber (section 3.3).
- A backplane MUST deliver events to each node in a single total order per topic; it MAY be at-least-once if the node
  de-duplicates before publishing to the local broker.
- Unknown SSE event names and unknown JSON fields MUST be ignored by clients, so new fields and frame types can be added
  without breaking v0.1 clients.
