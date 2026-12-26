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

    /// <summary>Maximum number of topics a single session may be subscribed to. Default <c>256</c>.</summary>
    public int MaxTopicsPerSession { get; set; } = 256;

    /// <summary>Maximum number of live topics (ring buffers) held by the broker. Default <c>10_000</c>.</summary>
    public int MaxTotalTopics { get; set; } = 10_000;

    /// <summary>Sustained <c>POST /ticket</c> requests per minute per caller. <c>0</c> disables the limit. Default <c>60</c>.</summary>
    public int TicketRateLimitPerMinute { get; set; } = 60;

    /// <summary>Burst capacity for <c>POST /ticket</c> per caller. Default <c>20</c>.</summary>
    public int TicketRateLimitBurst { get; set; } = 20;

    /// <summary>Sustained <c>POST /sessions/{connId}/subs</c> requests per minute per caller. <c>0</c> disables the limit. Default <c>120</c>.</summary>
    public int SubsRateLimitPerMinute { get; set; } = 120;

    /// <summary>Burst capacity for <c>POST /sessions/{connId}/subs</c> per caller. Default <c>30</c>.</summary>
    public int SubsRateLimitBurst { get; set; } = 30;

    /// <summary>Maximum number of frames written to the response before a flush. Default <c>64</c>.</summary>
    public int MaxFlushBatchFrames { get; set; } = 64;

    /// <summary>Maximum number of bytes written to the response before a flush. Default <c>65_536</c>.</summary>
    public int MaxFlushBatchBytes { get; set; } = 65_536;

    /// <summary>
    /// Validates the option values and throws <see cref="ArgumentException"/> when a value is out of range.
    /// </summary>
    public void Validate()
    {
        if (MaxTopicsPerSession <= 0)
        {
            throw new ArgumentException("MaxTopicsPerSession must be greater than zero.", nameof(MaxTopicsPerSession));
        }

        if (MaxTotalTopics <= 0)
        {
            throw new ArgumentException("MaxTotalTopics must be greater than zero.", nameof(MaxTotalTopics));
        }

        if (TicketRateLimitPerMinute < 0)
        {
            throw new ArgumentException("TicketRateLimitPerMinute must be zero (disabled) or positive.", nameof(TicketRateLimitPerMinute));
        }

        if (TicketRateLimitBurst <= 0)
        {
            throw new ArgumentException("TicketRateLimitBurst must be greater than zero.", nameof(TicketRateLimitBurst));
        }

        if (SubsRateLimitPerMinute < 0)
        {
            throw new ArgumentException("SubsRateLimitPerMinute must be zero (disabled) or positive.", nameof(SubsRateLimitPerMinute));
        }

        if (SubsRateLimitBurst <= 0)
        {
            throw new ArgumentException("SubsRateLimitBurst must be greater than zero.", nameof(SubsRateLimitBurst));
        }

        if (MaxFlushBatchFrames <= 0)
        {
            throw new ArgumentException("MaxFlushBatchFrames must be greater than zero.", nameof(MaxFlushBatchFrames));
        }

        if (MaxFlushBatchBytes <= 0)
        {
            throw new ArgumentException("MaxFlushBatchBytes must be greater than zero.", nameof(MaxFlushBatchBytes));
        }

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
