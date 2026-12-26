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
/// Subscribers are kept as a copy-on-write array per topic, so fanout is a flat loop with no lookups or enumerators.
/// Topics with no subscribers and no published frames are evicted, so subscribe/unsubscribe probes cannot leak memory.
/// </remarks>
public sealed class StreamBroker : IStreamPublisher
{
    /// <summary>Maximum topic length (matches the SQL backplane column size).</summary>
    public const int MaxTopicLength = 200;

    /// <summary>Deny reason when the session already holds <see cref="StreamFlowServerOptions.MaxTopicsPerSession"/> topics.</summary>
    public const string SessionTopicLimitReason = "session_topic_limit";

    /// <summary>Deny reason when the broker already holds <see cref="StreamFlowServerOptions.MaxTotalTopics"/> topics.</summary>
    public const string BrokerTopicLimitReason = "broker_topic_limit";

    private readonly StreamFlowServerOptions _options;
    private readonly IStreamSerializer _serializer;
    private readonly ITopicAuthorizer _authorizer;
    private readonly StreamFlowMetrics _metrics;

    private readonly ConcurrentDictionary<string, TopicState> _topics = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, StreamSession> _sessions = new(StringComparer.Ordinal);

    // Serializes creation of brand-new topics so concurrent creates cannot exceed MaxTotalTopics.
    private readonly object _topicCountGate = new();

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

    /// <summary>Number of live topics (ring buffers) held by the broker.</summary>
    public int TopicCount => _topics.Count;

    /// <summary>Number of sessions currently subscribed to <paramref name="topic"/> (0 when the topic does not exist).</summary>
    public int GetSubscriberCount(string topic)
    {
        ArgumentNullException.ThrowIfNull(topic);
        return _topics.TryGetValue(topic, out TopicState? state) ? state.Subscribers.Length : 0;
    }

    /// <inheritdoc />
    /// <exception cref="InvalidOperationException">The topic does not exist and <see cref="StreamFlowServerOptions.MaxTotalTopics"/> is reached.</exception>
    public Task<StreamEnvelope> PublishAsync(StreamPublishRequest request, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        ct.ThrowIfCancellationRequested();
        EnsureValidTopic(request.Topic);

        SerializedStreamFrame? frame = null;
        long fanout = 0;

        while (frame is null)
        {
            TopicState state = GetOrCreateTopicStateOrThrow(request.Topic);
            lock (state.Gate)
            {
                if (state.Removed)
                {
                    // Raced with idle eviction; retry against the replacement state.
                    continue;
                }

                frame = state.Buffer.Append(request, _serializer);

                StreamSession[] subs = state.Subscribers;
                for (int i = 0; i < subs.Length; i++)
                {
                    if (Deliver(subs[i], frame))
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
            RemoveSubscription(session, topic);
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

            RemoveSubscription(session!, topic);
        }

        return Task.FromResult(SubscribeStatus.Ok);
    }

    /// <summary>
    /// Evicts every topic that has no subscribers and has never been published to, so subscribe/unsubscribe probes
    /// cannot accumulate empty ring buffers. Returns the number of evicted topics.
    /// </summary>
    public int PruneIdleTopics()
    {
        int evicted = 0;
        foreach (KeyValuePair<string, TopicState> entry in _topics)
        {
            lock (entry.Value.Gate)
            {
                if (TryEvictIdleLocked(entry.Key, entry.Value))
                {
                    evicted++;
                }
            }
        }

        return evicted;
    }

    /// <summary>Returns the current cursor for a topic (creating an empty buffer if needed).</summary>
    /// <exception cref="InvalidOperationException">The topic does not exist and <see cref="StreamFlowServerOptions.MaxTotalTopics"/> is reached.</exception>
    public StreamCursor GetTopicCursor(string topic)
    {
        EnsureValidTopic(topic);
        while (true)
        {
            TopicState state = GetOrCreateTopicStateOrThrow(topic);
            lock (state.Gate)
            {
                if (!state.Removed)
                {
                    return state.Buffer.CurrentCursor;
                }
            }
        }
    }

    /// <summary>
    /// Replaces the topic's ring buffer with a new epoch and sends a <c>resync</c> frame to every subscriber.
    /// </summary>
    /// <param name="topic">Topic to reset.</param>
    /// <param name="epoch">Optional explicit epoch (deterministic tests); <see langword="null"/> generates one.</param>
    /// <exception cref="InvalidOperationException">The topic does not exist and <see cref="StreamFlowServerOptions.MaxTotalTopics"/> is reached.</exception>
    public StreamCursor ResetTopicEpoch(string topic, string? epoch = null)
    {
        EnsureValidTopic(topic);

        while (true)
        {
            TopicState state = GetOrCreateTopicStateOrThrow(topic);
            lock (state.Gate)
            {
                if (state.Removed)
                {
                    continue;
                }

                var buffer = new TopicRingBuffer(topic, _options.RingBufferCapacity, epoch);
                state.Buffer = buffer;
                StreamCursor cursor = buffer.CurrentCursor;

                StreamSession[] subs = state.Subscribers;
                if (subs.Length > 0)
                {
                    SerializedStreamFrame resync = CreateResyncFrame(topic, cursor);
                    for (int i = 0; i < subs.Length; i++)
                    {
                        if (Deliver(subs[i], resync))
                        {
                            _metrics.IncrementResyncTriggers();
                        }
                    }
                }

                return cursor;
            }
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

        // Cheap pre-check so a session at its cap cannot create (and leak) brand-new topics.
        if (!session.IsSubscribed(topic) && session.TopicCount >= _options.MaxTopicsPerSession)
        {
            return Deny(topic, SessionTopicLimitReason);
        }

        while (true)
        {
            TopicState? state = TryGetOrCreateTopicState(topic);
            if (state is null)
            {
                return Deny(topic, BrokerTopicLimitReason);
            }

            lock (state.Gate)
            {
                if (state.Removed)
                {
                    continue;
                }

                if (!session.TryAddTopic(topic, _options.MaxTopicsPerSession))
                {
                    // Lost a race against concurrent subscribes on the same session; drop the topic if we created it.
                    TryEvictIdleLocked(topic, state);
                    return Deny(topic, SessionTopicLimitReason);
                }

                return SubscribeLocked(session, item, state);
            }
        }
    }

    /// <summary>Replays/registers <paramref name="session"/> on <paramref name="state"/>. Caller holds <c>state.Gate</c>.</summary>
    private TopicSubscribeResult SubscribeLocked(StreamSession session, TopicSubscribeItem item, TopicState state)
    {
        string topic = item.Topic;
        {
            TopicRingBuffer buffer = state.Buffer;
            bool alreadySubscribed = state.ContainsSubscriber(session.ConnId);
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

            state.AddOrUpdateSubscriber(session);

            // RemoveSession closes the session before unregistering; if it raced past this topic, undo ourselves.
            Interlocked.MemoryBarrier();
            if (session.IsClosed)
            {
                state.RemoveSubscriber(session.ConnId);
                session.TryRemoveTopic(topic);
                TryEvictIdleLocked(topic, state);
            }

            return new TopicSubscribeResult(topic, cursor.Epoch, cursor.Seq, allowed: true, replayed: replayed, resyncRequired: resyncRequired);
        }
    }

    /// <summary>Removes <paramref name="session"/> from <paramref name="topic"/> under the topic gate and evicts the topic if idle.</summary>
    private void RemoveSubscription(StreamSession session, string topic)
    {
        if (!_topics.TryGetValue(topic, out TopicState? state))
        {
            session.TryRemoveTopic(topic);
            return;
        }

        lock (state.Gate)
        {
            // Both sides are mutated under the gate so a concurrent subscribe can never leave them inconsistent.
            session.TryRemoveTopic(topic);
            if (!state.Removed)
            {
                state.RemoveSubscriber(session.ConnId);
                TryEvictIdleLocked(topic, state);
            }
        }
    }

    /// <summary>Must be called while holding <c>state.Gate</c>.</summary>
    private bool TryEvictIdleLocked(string topic, TopicState state)
    {
        if (state.Removed || state.Subscribers.Length != 0 || state.Buffer.Seq != 0)
        {
            return false;
        }

        state.Removed = true;
        _topics.TryRemove(new KeyValuePair<string, TopicState>(topic, state));
        return true;
    }

    private static TopicSubscribeResult Deny(string topic, string reason) =>
        new(topic, string.Empty, 0, allowed: false, denyReason: reason);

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

    /// <summary>Returns the topic state, creating it when absent; <see langword="null"/> when <c>MaxTotalTopics</c> is reached.</summary>
    private TopicState? TryGetOrCreateTopicState(string topic)
    {
        if (_topics.TryGetValue(topic, out TopicState? existing))
        {
            return existing;
        }

        lock (_topicCountGate)
        {
            if (_topics.TryGetValue(topic, out existing))
            {
                return existing;
            }

            // Evictions only shrink the count, so checking under the creation gate is race-free.
            if (_topics.Count >= _options.MaxTotalTopics)
            {
                return null;
            }

            var created = new TopicState(new TopicRingBuffer(topic, _options.RingBufferCapacity));
            _topics[topic] = created;
            return created;
        }
    }

    private TopicState GetOrCreateTopicStateOrThrow(string topic) =>
        TryGetOrCreateTopicState(topic)
        ?? throw new InvalidOperationException($"The broker topic limit ({_options.MaxTotalTopics}) has been reached; topic '{topic}' cannot be created.");

    private static bool IsValidTopic(string? topic) =>
        !string.IsNullOrWhiteSpace(topic) && topic.Length <= MaxTopicLength;

    private static void EnsureValidTopic(string topic)
    {
        if (!IsValidTopic(topic))
        {
            throw new ArgumentException($"Topic must be non-empty and at most {MaxTopicLength} characters.", nameof(topic));
        }
    }

    /// <remarks>All mutations happen under <see cref="Gate"/>.</remarks>
    private sealed class TopicState
    {
        private readonly Dictionary<string, StreamSession> _subscriberIndex = new(StringComparer.Ordinal);

        /// <summary>Copy-on-write snapshot of subscribers; replaced atomically on every membership change.</summary>
        public volatile StreamSession[] Subscribers = Array.Empty<StreamSession>();

        public TopicState(TopicRingBuffer buffer) => Buffer = buffer;

        public object Gate { get; } = new();

        public TopicRingBuffer Buffer { get; set; }

        /// <summary>Set (under <see cref="Gate"/>) once the state was evicted from the topic map; callers must retry.</summary>
        public bool Removed { get; set; }

        public bool ContainsSubscriber(string connId) => _subscriberIndex.ContainsKey(connId);

        public void AddOrUpdateSubscriber(StreamSession session)
        {
            if (_subscriberIndex.TryGetValue(session.ConnId, out StreamSession? existing) && ReferenceEquals(existing, session))
            {
                return;
            }

            _subscriberIndex[session.ConnId] = session;
            PublishSnapshot();
        }

        public bool RemoveSubscriber(string connId)
        {
            if (!_subscriberIndex.Remove(connId))
            {
                return false;
            }

            PublishSnapshot();
            return true;
        }

        private void PublishSnapshot()
        {
            if (_subscriberIndex.Count == 0)
            {
                Subscribers = Array.Empty<StreamSession>();
                return;
            }

            var snapshot = new StreamSession[_subscriberIndex.Count];
            _subscriberIndex.Values.CopyTo(snapshot, 0);
            Subscribers = snapshot;
        }
    }
}
