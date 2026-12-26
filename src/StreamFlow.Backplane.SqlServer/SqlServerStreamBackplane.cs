using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using StreamFlow.Abstractions;

namespace StreamFlow.Backplane.SqlServer;

/// <summary>
/// Result of a single <see cref="SqlServerStreamBackplane.DrainOnceAsync"/> pass.
/// </summary>
/// <param name="Watermark">Highest <c>RowVer</c> delivered (or the input watermark when nothing advanced).</param>
/// <param name="Delivered">Rows handed to the message callback.</param>
/// <param name="Skipped">Rows ignored because their <c>RowVer</c> was not above the watermark (duplicates/out of order).</param>
/// <param name="HasMore"><see langword="true"/> when the batch was full and another read should follow immediately.</param>
public sealed record SqlDrainResult(byte[] Watermark, int Delivered, int Skipped, bool HasMore);

/// <summary>
/// Gap-free SQL Server backplane: every node tails the event table in strict <c>RowVer</c> order, gated by
/// <c>MIN_ACTIVE_ROWVERSION()</c>, and republishes each row into its local broker.
/// </summary>
/// <remarks>
/// Events published on this node are not short-circuited locally: they are delivered through the same poll loop as
/// events from other nodes, so all nodes observe one identical <c>RowVer</c> order. The in-memory watermark
/// de-duplicates rows that a read might return again.
/// </remarks>
public sealed partial class SqlServerStreamBackplane : IStreamBackplane, IAsyncDisposable
{
    private static readonly TimeSpan s_maxBackoff = TimeSpan.FromSeconds(30);
    private const int MaxPruneBatchesPerPass = 100;

    private readonly SqlServerBackplaneOptions _options;
    private readonly ISqlStreamEventStore _store;
    private readonly IStreamWakeSignal _wakeSignal;
    private readonly ILogger _logger;
    private readonly object _lifecycleGate = new();

    private CancellationTokenSource? _cts;
    private Task? _loop;
    private bool _isStarting;
    private byte[] _watermark = RowVersionHelper.Zero;
    private long _deliveredCount;

    public SqlServerStreamBackplane(
        SqlServerBackplaneOptions options,
        ISqlStreamEventStore store,
        IStreamWakeSignal wakeSignal,
        ILogger<SqlServerStreamBackplane>? logger = null)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(store);
        ArgumentNullException.ThrowIfNull(wakeSignal);
        options.Validate();

        _options = options;
        _store = store;
        _wakeSignal = wakeSignal;
        _logger = (ILogger?)logger ?? NullLogger.Instance;
        NodeId = Environment.MachineName + ":" + Guid.NewGuid().ToString("N").Substring(0, 8);
    }

    /// <summary>Diagnostic identifier of this node.</summary>
    public string NodeId { get; }

    /// <summary>Copy of the last delivered <c>RowVer</c>.</summary>
    public byte[] Watermark => (byte[])Volatile.Read(ref _watermark).Clone();

    /// <summary>Total rows delivered to the local broker.</summary>
    public long DeliveredCount => Interlocked.Read(ref _deliveredCount);

    /// <summary><see langword="true"/> while starting or while the poll loop is running.</summary>
    public bool IsRunning
    {
        get
        {
            lock (_lifecycleGate)
            {
                return _isStarting || (_loop is { IsCompleted: false });
            }
        }
    }

    /// <inheritdoc />
    public async Task PublishAsync(StreamPublishRequest request, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        await _store.AppendAsync(request, ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task StartAsync(Func<StreamPublishRequest, CancellationToken, Task> onMessage, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(onMessage);

        lock (_lifecycleGate)
        {
            if (_isStarting || (_loop is { IsCompleted: false }))
            {
                throw new InvalidOperationException("The backplane is already running.");
            }

            _isStarting = true;
        }

        byte[]? initialWatermark = null;
        try
        {
            // Capture the initial watermark before returning so events published immediately after StartAsync are not skipped.
            initialWatermark = await _store.GetSafeWatermarkAsync(ct).ConfigureAwait(false);
            Volatile.Write(ref _watermark, initialWatermark);
            LogWatermark(NodeId, RowVersionHelper.ToHex(initialWatermark));
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            lock (_lifecycleGate)
            {
                _isStarting = false;
            }

            throw;
        }
        catch (Exception ex)
        {
            // Defer watermark capture to the poll loop's retry/backoff path when SQL Server is briefly unavailable at startup.
            LogPollFailed(ex, NodeId, 1, _options.PollInterval.TotalMilliseconds);
        }

        lock (_lifecycleGate)
        {
            _cts?.Dispose();
            _cts = CancellationTokenSource.CreateLinkedTokenSource(ct);
            CancellationToken token = _cts.Token;
            byte[]? captured = initialWatermark;
            _loop = Task.Run(() => RunLoopAsync(onMessage, captured, token), CancellationToken.None);
            _isStarting = false;
        }

        LogStarted(NodeId);
    }

    /// <inheritdoc />
    public async Task StopAsync(CancellationToken ct = default)
    {
        Task? loop;
        lock (_lifecycleGate)
        {
            loop = _loop;
            _cts?.Cancel();
        }

        if (loop is null)
        {
            return;
        }

        try
        {
            await loop.WaitAsync(ct).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            // Loop cancelled or caller gave up waiting.
        }

        LogStopped(NodeId);
    }

    public async ValueTask DisposeAsync()
    {
        await StopAsync(CancellationToken.None).ConfigureAwait(false);
        lock (_lifecycleGate)
        {
            _cts?.Dispose();
            _cts = null;
        }
    }

    /// <summary>
    /// Reads one batch after <paramref name="lastRowVer"/> and delivers it in strict ascending <c>RowVer</c> order.
    /// </summary>
    /// <remarks>
    /// Rows whose <c>RowVer</c> is not strictly greater than the running watermark are skipped (de-duplication).
    /// If <paramref name="onDeliveryError"/> is supplied, a failing row is reported and skipped so one poison row cannot
    /// stall every node; otherwise the exception propagates and the batch will be re-read (at-least-once).
    /// Gap-freedom relies on the store honouring <c>MIN_ACTIVE_ROWVERSION()</c>; this method never re-orders around gaps.
    /// </remarks>
    public static async Task<SqlDrainResult> DrainOnceAsync(
        ISqlStreamEventStore store,
        byte[] lastRowVer,
        int batchSize,
        Func<StreamPublishRequest, CancellationToken, Task> onMessage,
        Action<SqlStreamEventRow, Exception>? onDeliveryError = null,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(store);
        ArgumentNullException.ThrowIfNull(lastRowVer);
        ArgumentNullException.ThrowIfNull(onMessage);
        if (batchSize <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(batchSize), "Batch size must be greater than zero.");
        }

        IReadOnlyList<SqlStreamEventRow> rows = await store.ReadAfterAsync(lastRowVer, batchSize, ct).ConfigureAwait(false);
        if (rows.Count == 0)
        {
            return new SqlDrainResult(lastRowVer, 0, 0, false);
        }

        IReadOnlyList<SqlStreamEventRow> ordered = EnsureAscending(rows);
        byte[] watermark = lastRowVer;
        int delivered = 0;
        int skipped = 0;

        foreach (SqlStreamEventRow row in ordered)
        {
            ct.ThrowIfCancellationRequested();

            if (row.RowVer is null || row.RowVer.Length != RowVersionHelper.Length || !RowVersionHelper.IsGreaterThan(row.RowVer, watermark))
            {
                skipped++;
                continue;
            }

            try
            {
                await onMessage(row.ToPublishRequest(), ct).ConfigureAwait(false);
                delivered++;
            }
            catch (Exception ex) when (onDeliveryError is not null && !(ex is OperationCanceledException && ct.IsCancellationRequested))
            {
                onDeliveryError?.Invoke(row, ex);
            }

            watermark = row.RowVer;
        }

        return new SqlDrainResult(watermark, delivered, skipped, rows.Count >= batchSize);
    }

    private async Task RunLoopAsync(Func<StreamPublishRequest, CancellationToken, Task> onMessage, byte[]? initialWatermark, CancellationToken ct)
    {
        byte[]? watermark = initialWatermark;
        int failures = 0;
        DateTimeOffset nextPrune = DateTimeOffset.UtcNow + _options.PruneInterval;

        while (!ct.IsCancellationRequested)
        {
            try
            {
                if (watermark is null)
                {
                    watermark = await _store.GetSafeWatermarkAsync(ct).ConfigureAwait(false);
                    Volatile.Write(ref _watermark, watermark);
                    LogWatermark(NodeId, RowVersionHelper.ToHex(watermark));
                }

                SqlDrainResult result = await DrainOnceAsync(_store, watermark, _options.BatchSize, onMessage, OnDeliveryError, ct)
                    .ConfigureAwait(false);
                watermark = result.Watermark;
                Volatile.Write(ref _watermark, watermark);
                if (result.Delivered > 0)
                {
                    Interlocked.Add(ref _deliveredCount, result.Delivered);
                }

                failures = 0;

                if (DateTimeOffset.UtcNow >= nextPrune)
                {
                    await PruneAsync(ct).ConfigureAwait(false);
                    nextPrune = DateTimeOffset.UtcNow + _options.PruneInterval;
                }

                if (!result.HasMore)
                {
                    await _wakeSignal.WaitAsync(_options.PollInterval, ct).ConfigureAwait(false);
                }
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                failures++;
                TimeSpan delay = ComputeBackoff(failures);
                LogPollFailed(ex, NodeId, failures, delay.TotalMilliseconds);
                try
                {
                    await Task.Delay(delay, ct).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
            }
        }
    }

    private async Task PruneAsync(CancellationToken ct)
    {
        try
        {
            DateTimeOffset cutoff = DateTimeOffset.UtcNow.AddMinutes(-_options.RetentionMinutes);
            int total = 0;
            for (int i = 0; i < MaxPruneBatchesPerPass; i++)
            {
                int deleted = await _store.PruneOlderThanAsync(cutoff, _options.PruneBatchSize, ct).ConfigureAwait(false);
                total += deleted;
                if (deleted < _options.PruneBatchSize)
                {
                    break;
                }
            }

            if (total > 0)
            {
                LogPruned(NodeId, total);
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            // Pruning is best effort and must never stall delivery.
            LogPruneFailed(ex, NodeId);
        }
    }

    private void OnDeliveryError(SqlStreamEventRow row, Exception ex) =>
        LogDeliveryFailed(ex, NodeId, row.EventId, row.Topic);

    private TimeSpan ComputeBackoff(int failures)
    {
        double ms = _options.PollInterval.TotalMilliseconds * Math.Pow(2, Math.Min(failures, 16));
        return TimeSpan.FromMilliseconds(Math.Min(ms, s_maxBackoff.TotalMilliseconds));
    }

    private static IReadOnlyList<SqlStreamEventRow> EnsureAscending(IReadOnlyList<SqlStreamEventRow> rows)
    {
        for (int i = 1; i < rows.Count; i++)
        {
            byte[]? previous = rows[i - 1].RowVer;
            byte[]? current = rows[i].RowVer;
            if (previous is null || current is null
                || previous.Length != RowVersionHelper.Length || current.Length != RowVersionHelper.Length
                || RowVersionHelper.Compare(previous, current) > 0)
            {
                var copy = new List<SqlStreamEventRow>(rows);
                copy.Sort(static (a, b) => CompareRows(a, b));
                return copy;
            }
        }

        return rows;
    }

    private static int CompareRows(SqlStreamEventRow a, SqlStreamEventRow b)
    {
        bool aValid = a.RowVer is { Length: RowVersionHelper.Length };
        bool bValid = b.RowVer is { Length: RowVersionHelper.Length };
        if (!aValid || !bValid)
        {
            return aValid == bValid ? 0 : (aValid ? 1 : -1);
        }

        return RowVersionHelper.Compare(a.RowVer, b.RowVer);
    }

    [LoggerMessage(EventId = 1, Level = LogLevel.Information, Message = "StreamFlow SQL backplane started on node {NodeId}.")]
    private partial void LogStarted(string nodeId);

    [LoggerMessage(EventId = 2, Level = LogLevel.Information, Message = "StreamFlow SQL backplane stopped on node {NodeId}.")]
    private partial void LogStopped(string nodeId);

    [LoggerMessage(EventId = 3, Level = LogLevel.Debug, Message = "StreamFlow SQL backplane node {NodeId} tailing from RowVer {Watermark}.")]
    private partial void LogWatermark(string nodeId, string watermark);

    [LoggerMessage(EventId = 4, Level = LogLevel.Warning, Message = "StreamFlow SQL backplane poll failed on node {NodeId} (attempt {Failures}); retrying in {DelayMs} ms.")]
    private partial void LogPollFailed(Exception ex, string nodeId, int failures, double delayMs);

    [LoggerMessage(EventId = 5, Level = LogLevel.Error, Message = "StreamFlow SQL backplane node {NodeId} failed to deliver event {EventId} on topic {Topic}; skipping.")]
    private partial void LogDeliveryFailed(Exception ex, string nodeId, long eventId, string topic);

    [LoggerMessage(EventId = 6, Level = LogLevel.Debug, Message = "StreamFlow SQL backplane node {NodeId} pruned {Count} rows.")]
    private partial void LogPruned(string nodeId, int count);

    [LoggerMessage(EventId = 7, Level = LogLevel.Warning, Message = "StreamFlow SQL backplane prune failed on node {NodeId}.")]
    private partial void LogPruneFailed(Exception ex, string nodeId);
}
