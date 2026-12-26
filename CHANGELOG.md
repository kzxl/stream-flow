# Changelog

All notable changes to StreamFlow are documented in this file.

## [0.1.1] - 2026-12-26

### Added
- **Copy-on-Write flat-array fanout** in `StreamBroker` (`volatile StreamSession[]` swapped under topic gate) replacing per-publish `ConcurrentDictionary` enumeration.
- **Zero-allocation `TokenBucketRateLimiter`** and `KeyedRateLimiter` protecting `POST /rt/ticket` and `POST /rt/sessions/{connId}/subs` (`429 Too Many Requests` with `Retry-After`).
- **Topic caps & idle eviction**: `MaxTopicsPerSession`, `MaxTotalTopics`, and `PruneIdleTopics()`.
- **Bounded progressive flush** in `PumpAsync` (`MaxFlushBatchFrames`, `MaxFlushBatchBytes`).
- **`StreamNetworkWatcher`** (debounced `NetworkChange` monitoring) + `SseStreamClient.TriggerReconnectNow()` for fast reconnect across Wi-Fi/LAN/VPN changes.
- **Bounded O(1) LRU version table** (`MaxTrackedKeys = 50,000`) in both `StreamCoalescingBuffer` (.NET) and `StreamCoalescer` (TypeScript), with unified tombstone-expiry parity.
- **Real loopback `TcpListener` chunked SSE watchdog test** executing on `.NET Framework 4.6.2`.
- **Live demo apps & README visual proof**: `samples/StreamFlow.Demo.Server` (`net9.0` + Living Slate web dashboard) and `samples/StreamFlow.Demo.WinForms` (`net462;net8.0-windows`) with three captured PNG screenshots in `docs/images/`.

### Fixed
- Acquired topic gate on `UnsubscribeSessionAsync` / `RemoveSession` to prevent leaked subscribers under concurrent churn.
- Switched SQL backplane `CreatedAtUtc` inserts to server-side `SYSUTCDATETIME()` to prevent premature retention pruning on clock skew or backfill.
- Retained strong references to hardened `ServicePoint` instances (cap 256) and raised `ServicePointManager.DefaultConnectionLimit` on `net462`.
- Added a 5-second floor for initial HTTP response-header waits so short heartbeat watchdogs do not choke cold-start `net462` connects.
- Replaced tight 2-second `Task.Run` spin loops in `StreamBrokerHardeningTests` with deterministic `LongRunning` workers.

### Performance (`.NET 9.0.23 X64`, 2,000 events)
- **100 subscribers:** `29.26 ms` → **`21.60 ms`** (`9.26M frames/s`, `19.93×` faster than naive JSON, `182.55×` less allocation, `0` Gen0 GCs).
- **500 subscribers:** `164.95 ms` → **`104.39 ms`** (`9.58M frames/s`, `8.83×` faster than naive JSON, `529.14×` less allocation, `0` Gen0 GCs).

## [0.1.0] - 2026-12-26

### Added
- `StreamFlow.Abstractions` (`netstandard2.0;net8.0;net9.0`, zero external dependencies) with `IStreamTransport`, `IStreamSerializer`, and `IStreamBackplane` extension seams.
- `StreamFlow.Server` (`net8.0;net9.0`): immutable shared-byte SSE fanout, `epoch:seq` `TopicRingBuffer`, single-use CSPRNG ticket auth, dynamic `/rt/sessions/{connId}/subs`, and fixed `15s` heartbeat.
- `StreamFlow.Backplane.SqlServer` (`net8.0;net9.0`): SQL Server 2012+ gap-free tailing via `DECLARE @SafeRowVer BINARY(8) = MIN_ACTIVE_ROWVERSION()`, safe identifier validation, and retention pruning.
- `StreamFlow.Client` (`net462;netstandard2.0;net8.0`, zero external NuGet dependencies): built-in RFC 8259 JSON parser, WHATWG SSE parser, `net462` TLS 1.2 / `ConnectionLimit` / off-thread watchdog `Dispose()` hardening, and `StreamCoalescingBuffer` with monotonic `ver` guard, patch shallow-merge, delete tombstone TTL, and `origin` echo suppression.
- `StreamFlow.Client.WinForms` & `StreamFlow.Client.Wpf` (`net462;net8.0-windows`): batched UI-thread adapters.
- `@kzxl/stream-flow` (zero-dependency TypeScript client, `3,344 B` gzipped).
- Runnable benchmark harness (`benchmarks/StreamFlow.Benchmarks`), wire specification (`docs/PROTOCOL.md`), and xUnit test suites (`net9.0-windows` + real `net462`).
