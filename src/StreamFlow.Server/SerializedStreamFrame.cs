using StreamFlow.Abstractions;

namespace StreamFlow.Server;

/// <summary>
/// An envelope together with its immutable, pre-encoded SSE bytes. The same instance is shared by every subscriber (shared-byte fanout).
/// </summary>
/// <param name="Envelope">The broker-assigned envelope.</param>
/// <param name="SseBytes">Exact UTF-8 SSE frame bytes. Treat as read-only.</param>
public sealed record SerializedStreamFrame(StreamEnvelope Envelope, byte[] SseBytes);

/// <summary>
/// Outcome of a ring-buffer replay attempt.
/// </summary>
public enum ReplayStatus
{
    /// <summary>The client cursor equals the current cursor; nothing to replay.</summary>
    UpToDate = 0,

    /// <summary>The gap was still buffered and the missing frames were returned.</summary>
    Replayed = 1,

    /// <summary>The epoch differs, the cursor is ahead, or the gap was evicted; the client must reload a snapshot.</summary>
    RequireResync = 2
}

/// <summary>
/// Result of <see cref="TopicRingBuffer.TryReplay"/>.
/// </summary>
/// <param name="Status">Replay outcome.</param>
/// <param name="Frames">Pre-serialized frames in ascending sequence order (empty unless <see cref="ReplayStatus.Replayed"/>).</param>
/// <param name="CurrentCursor">Topic cursor observed atomically with the replay.</param>
public sealed record ReplayResult(ReplayStatus Status, SerializedStreamFrame[] Frames, StreamCursor CurrentCursor);
