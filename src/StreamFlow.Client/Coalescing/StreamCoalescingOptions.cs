using System;

namespace StreamFlow.Client;

/// <summary>
/// Options for <see cref="StreamCoalescingBuffer"/>.
/// </summary>
public sealed class StreamCoalescingOptions
{
    /// <summary>Timer flush period. Default 100 ms.</summary>
    public TimeSpan FlushInterval { get; set; } = TimeSpan.FromMilliseconds(100);

    /// <summary>How long a delete tombstone blocks stale upserts/patches for the same key. Default 45 s.</summary>
    public TimeSpan TombstoneTtl { get; set; } = TimeSpan.FromSeconds(45);

    /// <summary>How long a locally recorded mutation origin suppresses its server echo. Default 60 s.</summary>
    public TimeSpan EchoSuppressionTtl { get; set; } = TimeSpan.FromSeconds(60);

    /// <summary>Drop envelopes whose <c>Origin</c> matches a recorded local mutation. Default <see langword="true"/>.</summary>
    public bool SuppressSelfEcho { get; set; } = true;

    /// <summary>Start the periodic flush timer on construction. Default <see langword="true"/>.</summary>
    public bool AutoStartTimer { get; set; } = true;

    /// <summary>
    /// Upper bound of <c>(topic, key)</c> entries kept by the monotonic version guard. The least recently used entries
    /// are evicted beyond this bound so long sessions over unbounded key spaces cannot grow memory without limit.
    /// Default 50 000.
    /// </summary>
    public int MaxTrackedKeys { get; set; } = 50_000;

    /// <summary>Optional clock for deterministic TTL tests; defaults to <see cref="DateTimeOffset.UtcNow"/>.</summary>
    public Func<DateTimeOffset>? Clock { get; set; }
}
