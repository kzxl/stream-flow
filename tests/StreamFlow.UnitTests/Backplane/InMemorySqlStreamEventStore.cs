using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using StreamFlow.Abstractions;
using StreamFlow.Backplane.SqlServer;

namespace StreamFlow.UnitTests.Backplane;

/// <summary>
/// In-memory <see cref="ISqlStreamEventStore"/> that models SQL Server <c>rowversion</c> assignment, open transactions,
/// and <c>MIN_ACTIVE_ROWVERSION()</c> gating exactly like <see cref="SqlStreamQueries.ReadBatchSql"/>.
/// </summary>
internal sealed class InMemorySqlStreamEventStore : ISqlStreamEventStore
{
    private readonly object _gate = new();
    private readonly List<StoredRow> _rows = new();
    private readonly IStreamWakeSignal? _wakeSignal;
    private long _nextEventId = 1;
    private ulong _nextRowVer = 1;

    public InMemorySqlStreamEventStore(IStreamWakeSignal? wakeSignal = null) => _wakeSignal = wakeSignal;

    /// <summary>When <see langword="false"/>, reads ignore open transactions (the naive, gap-prone strategy).</summary>
    public bool HonourMinActiveRowVersion { get; set; } = true;

    public int ReadCalls { get; private set; }

    /// <summary>Inserts a row inside a still-open transaction with an explicit <c>EventId</c>/<c>RowVer</c>.</summary>
    public void BeginInsert(long eventId, ulong rowVer, string topic = "orders", string? key = null)
    {
        lock (_gate)
        {
            _rows.Add(new StoredRow(Row(eventId, rowVer, topic, key)) { Committed = false });
            _nextRowVer = Math.Max(_nextRowVer, rowVer + 1);
            _nextEventId = Math.Max(_nextEventId, eventId + 1);
        }
    }

    public void Commit(long eventId)
    {
        lock (_gate)
        {
            _rows.Single(r => r.Row.EventId == eventId).Committed = true;
        }

        NotifyPublished();
    }

    /// <summary>Equivalent of <c>MIN_ACTIVE_ROWVERSION()</c>: lowest uncommitted rowversion, else the next one to be assigned.</summary>
    public ulong MinActiveRowVersion
    {
        get
        {
            lock (_gate)
            {
                ulong[] open = _rows.Where(r => !r.Committed).Select(r => RowVersionHelper.ToUInt64(r.Row.RowVer)).ToArray();
                return open.Length > 0 ? open.Min() : _nextRowVer;
            }
        }
    }

    public Task EnsureSchemaAsync(CancellationToken ct = default) => Task.CompletedTask;

    public Task<long> AppendAsync(DbConnection connection, DbTransaction? transaction, StreamPublishRequest request, CancellationToken ct = default) =>
        AppendAsync(request, ct);

    public Task<long> AppendAsync(StreamPublishRequest request, CancellationToken ct = default)
    {
        long eventId;
        lock (_gate)
        {
            eventId = _nextEventId++;
            ulong rowVer = _nextRowVer++;
            _rows.Add(new StoredRow(new SqlStreamEventRow(
                eventId,
                RowVersionHelper.FromUInt64(rowVer),
                request.Topic,
                request.Op,
                request.Key,
                request.Version,
                request.Origin,
                request.PayloadJson,
                request.TimestampUtc ?? DateTimeOffset.UtcNow)) { Committed = true });
        }

        NotifyPublished();
        return Task.FromResult(eventId);
    }

    public void NotifyPublished() => _wakeSignal?.Notify();

    public Task<IReadOnlyList<SqlStreamEventRow>> ReadAfterAsync(byte[] lastRowVer, int batchSize, CancellationToken ct = default)
    {
        ulong last = RowVersionHelper.ToUInt64(lastRowVer);
        ulong minActive = MinActiveRowVersion;
        lock (_gate)
        {
            ReadCalls++;
            IReadOnlyList<SqlStreamEventRow> rows = _rows
                .Where(r => r.Committed)
                .Select(r => r.Row)
                .Where(r => RowVersionHelper.ToUInt64(r.RowVer) > last)
                .Where(r => !HonourMinActiveRowVersion || RowVersionHelper.ToUInt64(r.RowVer) < minActive)
                .OrderBy(r => RowVersionHelper.ToUInt64(r.RowVer))
                .Take(batchSize)
                .ToList();
            return Task.FromResult(rows);
        }
    }

    public Task<byte[]> GetSafeWatermarkAsync(CancellationToken ct = default)
    {
        ulong minActive = MinActiveRowVersion;
        lock (_gate)
        {
            ulong max = _rows
                .Where(r => r.Committed && RowVersionHelper.ToUInt64(r.Row.RowVer) < minActive)
                .Select(r => RowVersionHelper.ToUInt64(r.Row.RowVer))
                .DefaultIfEmpty(0UL)
                .Max();
            return Task.FromResult(RowVersionHelper.FromUInt64(max));
        }
    }

    public Task<int> PruneOlderThanAsync(DateTimeOffset cutoffUtc, int batchSize, CancellationToken ct = default) => Task.FromResult(0);

    internal static SqlStreamEventRow Row(long eventId, ulong rowVer, string topic = "orders", string? key = null) =>
        new(eventId, RowVersionHelper.FromUInt64(rowVer), topic, StreamOp.Upsert, key ?? "e" + eventId, eventId, null, "{\"id\":" + eventId + "}",
            new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));

    private sealed class StoredRow
    {
        public StoredRow(SqlStreamEventRow row) => Row = row;

        public SqlStreamEventRow Row { get; }

        public bool Committed { get; set; }
    }
}
