using System;

namespace StreamFlow.Abstractions;

/// <summary>
/// Input model used when publishing an event to a topic before the broker assigns <c>epoch</c> and <c>seq</c>.
/// </summary>
public sealed class StreamPublishRequest
{
    public StreamPublishRequest(
        string topic,
        StreamOp op,
        string? key = null,
        long version = 0,
        string? origin = null,
        string? payloadJson = null,
        DateTimeOffset? timestampUtc = null)
    {
        if (string.IsNullOrWhiteSpace(topic))
        {
            throw new ArgumentException("Topic must not be null or whitespace.", nameof(topic));
        }

        Topic = topic;
        Op = op;
        Key = key;
        Version = version;
        Origin = origin;
        PayloadJson = payloadJson;
        TimestampUtc = timestampUtc;
    }

    public string Topic { get; }

    public StreamOp Op { get; }

    public string? Key { get; }

    public long Version { get; }

    public string? Origin { get; }

    public string? PayloadJson { get; }

    public DateTimeOffset? TimestampUtc { get; }
}
