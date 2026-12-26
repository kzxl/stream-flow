using System.Threading;

namespace StreamFlow.Server;

/// <summary>
/// Lock-free broker counters.
/// </summary>
public sealed class StreamFlowMetrics
{
    private long _activeConnections;
    private long _publishedEvents;
    private long _fanoutFrames;
    private long _slowConsumerDrops;
    private long _replayHits;
    private long _resyncTriggers;
    private long _bytesSerialized;
    private long _bytesWritten;

    public long ActiveConnections => Interlocked.Read(ref _activeConnections);

    public long PublishedEvents => Interlocked.Read(ref _publishedEvents);

    public long FanoutFrames => Interlocked.Read(ref _fanoutFrames);

    public long SlowConsumerDrops => Interlocked.Read(ref _slowConsumerDrops);

    public long ReplayHits => Interlocked.Read(ref _replayHits);

    public long ResyncTriggers => Interlocked.Read(ref _resyncTriggers);

    public long BytesSerialized => Interlocked.Read(ref _bytesSerialized);

    public long BytesWritten => Interlocked.Read(ref _bytesWritten);

    public void ConnectionOpened() => Interlocked.Increment(ref _activeConnections);

    public void ConnectionClosed() => Interlocked.Decrement(ref _activeConnections);

    public void AddPublished(long bytesSerialized)
    {
        Interlocked.Increment(ref _publishedEvents);
        Interlocked.Add(ref _bytesSerialized, bytesSerialized);
    }

    public void AddBytesSerialized(long bytes) => Interlocked.Add(ref _bytesSerialized, bytes);

    public void AddFanoutFrames(long count) => Interlocked.Add(ref _fanoutFrames, count);

    public void IncrementSlowConsumerDrops() => Interlocked.Increment(ref _slowConsumerDrops);

    public void IncrementReplayHits() => Interlocked.Increment(ref _replayHits);

    public void IncrementResyncTriggers() => Interlocked.Increment(ref _resyncTriggers);

    public void AddBytesWritten(long bytes) => Interlocked.Add(ref _bytesWritten, bytes);

    /// <summary>Captures a point-in-time copy of all counters.</summary>
    public StreamFlowMetricsSnapshot Snapshot() => new(
        ActiveConnections,
        PublishedEvents,
        FanoutFrames,
        SlowConsumerDrops,
        ReplayHits,
        ResyncTriggers,
        BytesSerialized,
        BytesWritten);
}

/// <summary>
/// Immutable point-in-time copy of <see cref="StreamFlowMetrics"/>.
/// </summary>
public sealed record StreamFlowMetricsSnapshot(
    long ActiveConnections,
    long PublishedEvents,
    long FanoutFrames,
    long SlowConsumerDrops,
    long ReplayHits,
    long ResyncTriggers,
    long BytesSerialized,
    long BytesWritten);
