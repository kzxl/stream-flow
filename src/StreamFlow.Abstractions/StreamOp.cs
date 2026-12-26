namespace StreamFlow.Abstractions;

/// <summary>
/// Wire operation codes for StreamFlow change-feed envelopes.
/// </summary>
public enum StreamOp : byte
{
    /// <summary>Lightweight invalidation notification without entity payload.</summary>
    Signal = 0,

    /// <summary>Full entity insert or replacement identified by <see cref="StreamEnvelope.Key"/>.</summary>
    Upsert = 1,

    /// <summary>Partial entity delta identified by <see cref="StreamEnvelope.Key"/>.</summary>
    Patch = 2,

    /// <summary>Entity deletion tombstone identified by <see cref="StreamEnvelope.Key"/>.</summary>
    Delete = 3,

    /// <summary>Server instruction requiring the client to reload snapshot state for a topic.</summary>
    Resync = 4,

    /// <summary>Keep-alive heartbeat frame.</summary>
    Heartbeat = 5
}
