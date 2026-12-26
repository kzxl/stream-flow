using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Threading;
using System.Threading.Tasks;
using StreamFlow.Abstractions;

namespace StreamFlow.Server;

/// <summary>
/// Status of a session-scoped subscription operation.
/// </summary>
public enum SubscribeStatus
{
    /// <summary>The session exists and is owned by the caller.</summary>
    Ok = 0,

    /// <summary>The session does not exist (or already closed).</summary>
    NotFound = 1,

    /// <summary>The session belongs to a different user.</summary>
    Forbidden = 2
}

/// <summary>
/// In-process broker: per-topic ring buffers, session registry, and shared-byte fanout.
/// </summary>
/// <remarks>
/// Every topic has a gate lock. Publishing (append + fanout) and subscribing (replay + registration) both run under
/// that gate, so a subscriber never misses or duplicates a frame between its replay and its first live frame, and all
/// subscribers observe frames in sequence order. Enqueueing never blocks, so holding the gate during fanout is cheap.
/// </remarks>
public sealed class StreamBroker : IStreamPublisher
{
    /// <summary>Maximum topic length (matches the SQL backplane column size).</summary>
    public const int MaxTopicLength = 200;

    private readonly StreamFlowServerOptions _options;
    private readonly IStreamSerializer _serializer;
    private readonly ITopicAuthorizer _authorizer;
    private readonly StreamFlowMetrics _metrics;

    private readonly ConcurrentDictionary<string, TopicState> _topics = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, StreamSession> _sessions = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, ConcurrentDictionary<string, StreamSession>> _topicSessions = new(StringComparer.Ordinal);

    public StreamBroker(
        StreamFlowServerOptions options,
        IStreamSerializer serializer,
        ITopicAuthorizer authorizer,
        StreamFlowMetrics metrics)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(serializer);
        ArgumentNullException.ThrowIfNull(authorizer);
        ArgumentNullException.ThrowIfNull(metrics);
        options.Validate();

        _options = options;
        _serializer = serializer;
        _authorizer = authorizer;
        _metrics = metrics;
    }

    public StreamFlowServerOptions Options => _options;

    public StreamFlowMetrics Metrics => _metrics;

    /// <summary>Number of registered sessions.</summary>
    public int SessionCount => _sessions.Count;

    /// <inheritdoc />
    public Task<StreamEnvelope> PublishAsync(StreamPublishRequest request, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        ct.ThrowIfCancellationRequested();
        EnsureValidTopic(request.Topic);

        TopicState state = GetTopicState(request.Topic);
        SerializedStreamFrame frame;
        long fanout = 0;

        lock (state.Gate)
        {
            frame = state.Buffer.Append(request, _serializer);

            if (_topicSessions.TryGetValue(request.Topic, out ConcurrentDictionary<string, StreamSession>? subscribers))
            {
                foreach (KeyValuePair<string, StreamSession> entry in subscribers)
                {
                    if (Deliver(entry.Value, frame))
                    {
                        fanout++;
                    }
                }
            }
        }

        _metrics.AddPublished(frame.SseBytes.Length);
        if (fanout > 0)
        {
            _metrics.AddFanoutFrames(fanout);
        }

        return Task.FromResult(frame.Envelope);
    }

    /// <summary>Creates and registers a new session for <paramref name="auth"/>.</summary>
    public StreamSession CreateSession(StreamAuthContext auth)
    {
        ArgumentNullException.ThrowIfNull(auth);

        while (true)
        {
            var session = new StreamSession(auth, _options.SessionQueueCapacity);
            if (_sessions.TryAdd(session.ConnId, session))
            {
                _metrics.ConnectionOpened();
                return session;
            }
        }
    }

    public bool TryGetSession(string connId, [NotNullWhen(true)] out StreamSession? session)
    {
        ArgumentNullException.ThrowIfNull(connId);
        if (_sessions.TryGetValue(connId, out StreamSession? found))
        {
            session = found;
            return true;
        }

        session = null;
        return false;
    }

    /// <summary>Unregisters a session, removes all its subscriptions, and disposes it.</summary>
    public bool RemoveSession(string connId)
    {
        ArgumentNullException.ThrowIfNull(connId);
        if (!_sessions.TryRemove(connId, out StreamSession? session))
        {
            return false;
        }

        // Close first: a concurrent subscribe re-checks IsClosed after registering and undoes itself.
        session.Complete();
        foreach (string topic in session.Topics)
        {
            if (_topicSessions.TryGetValue(topic, out ConcurrentDictionary<string, StreamSession>? map))
            {
                map.TryRemove(connId, out _);
            }

            session.TryRemoveTopic(topic);
        }

        session.Dispose();
        _metrics.ConnectionClosed();
        return true;
    }

    /// <summary>
    /// Subscribes an existing session to topics, replaying buffered gaps or enqueueing <c>resync</c> frames.
    /// </summary>
    public async Task<(SubscribeStatus Status, IReadOnlyList<TopicSubscribeResult> Results)> SubscribeSessionAsync(
        string connId,
        StreamAuthContext caller,
        IReadOnlyList<TopicSubscribeItem> items,
        CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(connId);
        ArgumentNullException.ThrowIfNull(caller);
        ArgumentNullException.ThrowIfNull(items);

        SubscribeStatus status = ResolveSession(connId, caller, out StreamSession? session);
        if (status != SubscribeStatus.Ok)
        {
            return (status, Array.Empty<TopicSubscribeResult>());
        }

        var results = new List<TopicSubscribeResult>(items.Count);
        foreach (TopicSubscribeItem item in items)
        {
            ct.ThrowIfCancellationRequested();
            if (item is null)
            {
                continue;
            }

            if (!IsValidTopic(item.Topic))
            {
                results.Add(new TopicSubscribeResult(item.Topic, string.Empty, 0, allowed: false, denyReason: "invalid_topic"));
                continue;
            }

            bool allowed = await _authorizer.CanSubscribeAsync(caller, item.Topic, ct).ConfigureAwait(false);
            if (!allowed)
            {
                results.Add(new TopicSubscribeResult(item.Topic, string.Empty, 0, allowed: false, denyReason: "forbidden"));
                continue;
            }

            results.Add(SubscribeCore(session!, item));
        }

        return (SubscribeStatus.Ok, results);
    }

    /// <summary>Removes topic subscriptions from a session owned by <paramref name="caller"/>.</summary>
    public Task<SubscribeStatus> UnsubscribeSessionAsync(
        string connId,
        StreamAuthContext caller,
        IReadOnlyList<string> topics,
        CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(connId);
        ArgumentNullException.ThrowIfNull(caller);
        ArgumentNullException.ThrowIfNull(topics);
        ct.ThrowIfCancellationRequested();

        SubscribeStatus status = ResolveSession(connId, caller, out StreamSession? session);
        if (status != SubscribeStatus.Ok)
        {
            return Task.FromResult(status);
        }

        foreach (string topic in topics)
        {
            if (string.IsNullOrEmpty(topic))
            {
                continue;
            }

            if (_topicSessions.TryGetValue(topic, out ConcurrentDictionary<string, StreamSession>? map))
            {
                map.TryRemove(session!.ConnId, out _);
            }

            session!.TryRemoveTopic(topic);
        }

        return Task.FromResult(SubscribeStatus.Ok);
    }

    /// <summary>Returns the current cursor for a topic (creating an empty buffer if needed).</summary>
    public StreamCursor GetTopicCursor(string topic)
    {
        EnsureValidTopic(topic);
        return GetTopicState(topic).Buffer.CurrentCursor;
    }

    /// <summary>
    /// Replaces the topic's ring buffer with a new epoch and sends a <c>resync</c> frame to every subscriber.
    /// </summary>
    /// <param name="topic">Topic to reset.</param>
    /// <param name="epoch">Optional explicit epoch (deterministic tests); <see langword="null"/> generates one.</param>
    public StreamCursor ResetTopicEpoch(string topic, string? epoch = null)
    {
        EnsureValidTopic(topic);
        TopicState state = GetTopicState(topic);

        lock (state.Gate)
        {
            var buffer = new TopicRingBuffer(topic, _options.RingBufferCapacity, epoch);
            state.Buffer = buffer;
            StreamCursor cursor = buffer.CurrentCursor;

            if (_topicSessions.TryGetValue(topic, out ConcurrentDictionary<string, StreamSession>? subscribers) && !subscribers.IsEmpty)
            {
                SerializedStreamFrame resync = CreateResyncFrame(topic, cursor);
                foreach (KeyValuePair<string, StreamSession> entry in subscribers)
                {
                    if (Deliver(entry.Value, resync))
                    {
                        _metrics.IncrementResyncTriggers();
                    }
                }
            }

            return cursor;
        }
    }

    /// <summary>Builds a <c>resync</c> frame carrying the topic's current cursor (not stored in the ring buffer).</summary>
    public SerializedStreamFrame CreateResyncFrame(string topic) => CreateResyncFrame(topic, GetTopicCursor(topic));

    /// <summary>
    /// Builds one <c>resync</c> frame per subscribed topic for a session that overflowed and counts the triggers.
    /// </summary>
    public IReadOnlyList<SerializedStreamFrame> CreateOverflowResyncFrames(StreamSession session)
    {
        ArgumentNullException.ThrowIfNull(session);
        var frames = new List<SerializedStreamFrame>();
        foreach (string topic in session.Topics)
        {
            frames.Add(CreateResyncFrame(topic));
            _metrics.IncrementResyncTriggers();
        }

        return frames;
    }

    private TopicSubscribeResult SubscribeCore(StreamSession session, TopicSubscribeItem item)
    {
        string topic = item.Topic;
        TopicState state = GetTopicState(topic);

        lock (state.Gate)
        {
            TopicRingBuffer buffer = state.Buffer;
            ConcurrentDictionary<string, StreamSession> map =
                _topicSessions.GetOrAdd(topic, static _ => new ConcurrentDictionary<string, StreamSession>(StringComparer.Ordinal));

            bool alreadySubscribed = map.ContainsKey(session.ConnId);
            bool replayed = false;
            bool resyncRequired = false;
            StreamCursor cursor = buffer.CurrentCursor;

            if (!alreadySubscribed && (item.SinceEpoch is not null || item.SinceSeq is not null))
            {
                ReplayResult replay = buffer.TryReplay(item.SinceEpoch, item.SinceSeq ?? 0);
                cursor = replay.CurrentCursor;

                switch (replay.Status)
                {
                    case ReplayStatus.UpToDate:
                        break;

                    case ReplayStatus.Replayed when replay.Frames.Length <= session.AvailableCapacity:
                        long delivered = 0;
                        foreach (SerializedStreamFrame frame in replay.Frames)
                        {
                            if (Deliver(session, frame))
                            {
                                delivered++;
                            }
                        }

                        _metrics.AddFanoutFrames(delivered);
                        _metrics.IncrementReplayHits();
                        replayed = true;
                        break;

                    default:
                        // Epoch mismatch, cursor ahead, evicted gap, or gap larger than the free queue space.
                        resyncRequired = true;
                        Deliver(session, CreateResyncFrame(topic, cursor));
                        _metrics.IncrementResyncTriggers();
                        break;
                }
            }

            session.TryAddTopic(topic);
            map[session.ConnId] = session;

            if (session.IsClosed)
            {
                map.TryRemove(session.ConnId, out _);
                session.TryRemoveTopic(topic);
            }

            return new TopicSubscribeResult(topic, cursor.Epoch, cursor.Seq, allowed: true, replayed: replayed, resyncRequired: resyncRequired);
        }
    }

    private SubscribeStatus ResolveSession(string connId, StreamAuthContext caller, out StreamSession? session)
    {
        if (!_sessions.TryGetValue(connId, out session) || session.IsClosed)
        {
            session = null;
            return SubscribeStatus.NotFound;
        }

        if (!string.Equals(session.UserId, caller.UserId, StringComparison.Ordinal))
        {
            session = null;
            return SubscribeStatus.Forbidden;
        }

        return SubscribeStatus.Ok;
    }

    private bool Deliver(StreamSession session, SerializedStreamFrame frame)
    {
        if (session.TryEnqueue(frame))
        {
            return true;
        }

        if (session.IsOverflowed)
        {
            _metrics.IncrementSlowConsumerDrops();
        }

        return false;
    }

    private SerializedStreamFrame CreateResyncFrame(string topic, StreamCursor cursor)
    {
        var envelope = new StreamEnvelope(topic, cursor.Epoch, cursor.Seq, StreamOp.Resync, null, 0, null, DateTimeOffset.UtcNow, null);
        byte[] bytes = _serializer.SerializeSseFrame(envelope);
        _metrics.AddBytesSerialized(bytes.Length);
        return new SerializedStreamFrame(envelope, bytes);
    }

    private TopicState GetTopicState(string topic) =>
        _topics.GetOrAdd(topic, static (t, capacity) => new TopicState(new TopicRingBuffer(t, capacity)), _options.RingBufferCapacity);

    private static bool IsValidTopic(string? topic) =>
        !string.IsNullOrWhiteSpace(topic) && topic.Length <= MaxTopicLength;

    private static void EnsureValidTopic(string topic)
    {
        if (!IsValidTopic(topic))
        {
            throw new ArgumentException($"Topic must be non-empty and at most {MaxTopicLength} characters.", nameof(topic));
        }
    }

    private sealed class TopicState
    {
        public TopicState(TopicRingBuffer buffer) => Buffer = buffer;

        public object Gate { get; } = new();

        public TopicRingBuffer Buffer { get; set; }
    }
}
