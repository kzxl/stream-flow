using System;

namespace StreamFlow.Abstractions;

/// <summary>
/// Immutable wire envelope delivered to subscribers. Uses raw JSON string payloads to remain zero-dependency on net462.
/// </summary>
public sealed class StreamEnvelope
{
    public StreamEnvelope(
        string topic,
        string epoch,
        long seq,
        StreamOp op,
        string? key,
        long version,
        string? origin,
        DateTimeOffset timestampUtc,
        string? payloadJson)
    {
        Topic = topic ?? throw new ArgumentNullException(nameof(topic));
        Epoch = epoch ?? throw new ArgumentNullException(nameof(epoch));
        Seq = seq;
        Op = op;
        Key = key;
        Version = version;
        Origin = origin;
        TimestampUtc = timestampUtc;
        PayloadJson = payloadJson;
    }

    public string Topic { get; }

    public string Epoch { get; }

    public long Seq { get; }

    public StreamOp Op { get; }

    public string? Key { get; }

    public long Version { get; }

    public string? Origin { get; }

    public DateTimeOffset TimestampUtc { get; }

    public string? PayloadJson { get; }

    public StreamCursor Cursor => new StreamCursor(Epoch, Seq);
}
