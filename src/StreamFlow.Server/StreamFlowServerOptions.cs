using System;
using StreamFlow.Abstractions;

namespace StreamFlow.Server;

/// <summary>
/// Configuration for the in-process StreamFlow SSE broker and its HTTP endpoints.
/// </summary>
public sealed class StreamFlowServerOptions
{
    /// <summary>Number of pre-serialized frames retained per topic for gap replay. Default <c>1024</c>.</summary>
    public int RingBufferCapacity { get; set; } = 1024;

    /// <summary>Maximum number of frames queued per connection before the session is treated as a slow consumer. Default <c>256</c>.</summary>
    public int SessionQueueCapacity { get; set; } = 256;

    /// <summary>Fixed interval between <c>:ping</c> heartbeat comments. Default 15 seconds.</summary>
    public TimeSpan HeartbeatInterval { get; set; } = TimeSpan.FromSeconds(15);

    /// <summary>Lifetime of single-use stream tickets. Default 30 seconds.</summary>
    public TimeSpan TicketTtl { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>When <see langword="true"/>, unauthenticated callers may obtain tickets, open streams, and subscribe. Default <see langword="false"/>.</summary>
    public bool AllowAnonymous { get; set; }

    /// <summary>Route prefix used by <c>MapStreamFlow()</c> when no explicit prefix is supplied. Default <c>"/rt"</c>.</summary>
    public string RoutePrefix { get; set; } = StreamFrameConstants.DefaultRoutePrefix;

    /// <summary>
    /// Validates the option values and throws <see cref="ArgumentException"/> when a value is out of range.
    /// </summary>
    public void Validate()
    {
        if (RingBufferCapacity <= 0)
        {
            throw new ArgumentException("RingBufferCapacity must be greater than zero.", nameof(RingBufferCapacity));
        }

        if (SessionQueueCapacity <= 0)
        {
            throw new ArgumentException("SessionQueueCapacity must be greater than zero.", nameof(SessionQueueCapacity));
        }

        if (HeartbeatInterval <= TimeSpan.Zero || HeartbeatInterval.TotalMilliseconds > int.MaxValue)
        {
            throw new ArgumentException("HeartbeatInterval must be positive and fit in Int32 milliseconds.", nameof(HeartbeatInterval));
        }

        if (TicketTtl <= TimeSpan.Zero)
        {
            throw new ArgumentException("TicketTtl must be greater than zero.", nameof(TicketTtl));
        }

        if (RoutePrefix is null)
        {
            throw new ArgumentException("RoutePrefix must not be null.", nameof(RoutePrefix));
        }
    }
}
