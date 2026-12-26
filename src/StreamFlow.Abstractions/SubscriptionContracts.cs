using System;

namespace StreamFlow.Abstractions;

/// <summary>
/// Subscription request entry for a topic, optionally including the client's last known cursor for gap replay.
/// </summary>
public sealed class TopicSubscribeItem
{
    public TopicSubscribeItem(string topic, string? sinceEpoch = null, long? sinceSeq = null)
    {
        if (string.IsNullOrWhiteSpace(topic))
        {
            throw new ArgumentException("Topic must not be null or whitespace.", nameof(topic));
        }

        Topic = topic;
        SinceEpoch = sinceEpoch;
        SinceSeq = sinceSeq;
    }

    public string Topic { get; }

    public string? SinceEpoch { get; }

    public long? SinceSeq { get; }
}

/// <summary>
/// Result returned for each topic subscription request, carrying the topic's current <c>(epoch, seq)</c> cursor.
/// </summary>
public sealed class TopicSubscribeResult
{
    public TopicSubscribeResult(
        string topic,
        string epoch,
        long seq,
        bool allowed,
        string? denyReason = null,
        bool replayed = false,
        bool resyncRequired = false)
    {
        Topic = topic ?? throw new ArgumentNullException(nameof(topic));
        Epoch = epoch ?? string.Empty;
        Seq = seq;
        Allowed = allowed;
        DenyReason = denyReason;
        Replayed = replayed;
        ResyncRequired = resyncRequired;
    }

    public string Topic { get; }

    public string Epoch { get; }

    public long Seq { get; }

    public bool Allowed { get; }

    public string? DenyReason { get; }

    public bool Replayed { get; }

    public bool ResyncRequired { get; }
}
