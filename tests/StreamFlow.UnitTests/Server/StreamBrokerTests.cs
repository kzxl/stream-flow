using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using StreamFlow.Abstractions;
using StreamFlow.Server;
using StreamFlow.UnitTests.Infrastructure;
using Xunit;

namespace StreamFlow.UnitTests.Server;

public sealed class StreamBrokerTests
{
    private static readonly StreamAuthContext Alice = new("alice", isAuthenticated: true);
    private static readonly StreamAuthContext Bob = new("bob", isAuthenticated: true);

    [Fact]
    public async Task SharedByteFanout_FiftySessionsReceiveTheSameByteArrayInstance()
    {
        var serializer = new CountingSerializer();
        StreamBroker broker = CreateBroker(serializer: serializer);
        var sessions = new List<StreamSession>();
        for (int i = 0; i < 50; i++)
        {
            StreamSession session = broker.CreateSession(Alice);
            await SubscribeAsync(broker, session, "orders");
            sessions.Add(session);
        }

        Assert.Equal(0, serializer.Calls);
        Assert.Equal(0, broker.Metrics.BytesSerialized);

        StreamEnvelope published = await broker.PublishAsync(
            new StreamPublishRequest("orders", StreamOp.Upsert, "k1", 1, payloadJson: "{\"total\":10}"));

        var received = new List<SerializedStreamFrame>();
        foreach (StreamSession session in sessions)
        {
            Assert.True(session.Reader.TryRead(out SerializedStreamFrame? frame));
            Assert.False(session.Reader.TryRead(out _));
            received.Add(frame!);
        }

        byte[] first = received[0].SseBytes;
        Assert.All(received, frame => Assert.True(ReferenceEquals(first, frame.SseBytes)));
        Assert.All(received, frame => Assert.Same(published, frame.Envelope));

        Assert.Equal(1, serializer.Calls);
        Assert.Equal(1, broker.Metrics.PublishedEvents);
        Assert.Equal(first.Length, broker.Metrics.BytesSerialized);
        Assert.Equal(50, broker.Metrics.FanoutFrames);
    }

    [Fact]
    public async Task SlowConsumer_OverflowsWithoutBlockingPublisherOrHealthySibling()
    {
        StreamBroker broker = CreateBroker(o => o.SessionQueueCapacity = 4);
        StreamSession slow = broker.CreateSession(Alice);
        StreamSession healthy = broker.CreateSession(Alice);
        await SubscribeAsync(broker, slow, "orders");
        await SubscribeAsync(broker, healthy, "orders");

        var healthySeqs = new List<long>();
        for (int i = 1; i <= 7; i++)
        {
            Task<StreamEnvelope> publish = broker.PublishAsync(new StreamPublishRequest("orders", StreamOp.Signal));
            Assert.True(publish.IsCompletedSuccessfully, "PublishAsync must never block on a slow consumer.");

            while (healthy.Reader.TryRead(out SerializedStreamFrame? frame))
            {
                healthySeqs.Add(frame.Envelope.Seq);
            }

            if (i <= 4)
            {
                Assert.False(slow.IsOverflowed);
            }
        }

        Assert.True(slow.IsOverflowed);
        Assert.Equal(4, slow.QueueCapacity);
        Assert.Equal(0, slow.AvailableCapacity);
        Assert.False(healthy.IsOverflowed);
        Assert.Equal(new long[] { 1, 2, 3, 4, 5, 6, 7 }, healthySeqs.ToArray());

        // Publish #5 overflowed the queue; #6 and #7 were dropped against the already-overflowed session.
        Assert.Equal(3, broker.Metrics.SlowConsumerDrops);
        Assert.Equal(7 + 4, broker.Metrics.FanoutFrames);

        // Already-queued frames stay readable; the channel is completed so the pump can emit resync and close.
        var slowSeqs = new List<long>();
        while (slow.Reader.TryRead(out SerializedStreamFrame? frame))
        {
            slowSeqs.Add(frame.Envelope.Seq);
        }

        Assert.Equal(new long[] { 1, 2, 3, 4 }, slowSeqs.ToArray());
        Assert.True(slow.Reader.Completion.IsCompleted);

        IReadOnlyList<SerializedStreamFrame> resync = broker.CreateOverflowResyncFrames(slow);
        SerializedStreamFrame resyncFrame = Assert.Single(resync);
        Assert.Equal(StreamOp.Resync, resyncFrame.Envelope.Op);
        Assert.Equal(7, resyncFrame.Envelope.Seq);
        Assert.Equal(1, broker.Metrics.ResyncTriggers);
    }

    [Fact]
    public async Task SubscribeSession_OwnershipChecks()
    {
        StreamBroker broker = CreateBroker();
        StreamSession session = broker.CreateSession(Alice);
        var items = new[] { new TopicSubscribeItem("orders") };

        var notFound = await broker.SubscribeSessionAsync("does-not-exist", Alice, items, CancellationToken.None);
        Assert.Equal(SubscribeStatus.NotFound, notFound.Status);
        Assert.Empty(notFound.Results);

        var forbidden = await broker.SubscribeSessionAsync(session.ConnId, Bob, items, CancellationToken.None);
        Assert.Equal(SubscribeStatus.Forbidden, forbidden.Status);
        Assert.Empty(forbidden.Results);
        Assert.False(session.IsSubscribed("orders"));

        var ok = await broker.SubscribeSessionAsync(session.ConnId, Alice, items, CancellationToken.None);
        Assert.Equal(SubscribeStatus.Ok, ok.Status);
        TopicSubscribeResult result = Assert.Single(ok.Results);
        Assert.True(result.Allowed);
        Assert.Equal("orders", result.Topic);
        Assert.Equal(0, result.Seq);
        Assert.True(session.IsSubscribed("orders"));

        Assert.Equal(SubscribeStatus.Forbidden, await broker.UnsubscribeSessionAsync(session.ConnId, Bob, new[] { "orders" }, CancellationToken.None));
        Assert.Equal(SubscribeStatus.Ok, await broker.UnsubscribeSessionAsync(session.ConnId, Alice, new[] { "orders" }, CancellationToken.None));
        Assert.False(session.IsSubscribed("orders"));

        Assert.True(broker.RemoveSession(session.ConnId));
        Assert.False(broker.RemoveSession(session.ConnId));
        var closed = await broker.SubscribeSessionAsync(session.ConnId, Alice, items, CancellationToken.None);
        Assert.Equal(SubscribeStatus.NotFound, closed.Status);
    }

    [Fact]
    public async Task TopicAuthorizerDenial_ReturnsNotAllowedWithReason()
    {
        StreamBroker broker = CreateBroker(authorizer: new DenyTopicAuthorizer("secret"));
        StreamSession session = broker.CreateSession(Alice);

        var (status, results) = await broker.SubscribeSessionAsync(
            session.ConnId,
            Alice,
            new[] { new TopicSubscribeItem("secret"), new TopicSubscribeItem("public"), new TopicSubscribeItem(new string('x', 201)) },
            CancellationToken.None);

        Assert.Equal(SubscribeStatus.Ok, status);
        Assert.Equal(3, results.Count);

        Assert.False(results[0].Allowed);
        Assert.Equal("forbidden", results[0].DenyReason);
        Assert.True(results[1].Allowed);
        Assert.Null(results[1].DenyReason);
        Assert.False(results[2].Allowed);
        Assert.Equal("invalid_topic", results[2].DenyReason);

        Assert.False(session.IsSubscribed("secret"));
        Assert.True(session.IsSubscribed("public"));

        await broker.PublishAsync(new StreamPublishRequest("secret", StreamOp.Signal));
        Assert.False(session.Reader.TryRead(out _));
    }

    [Fact]
    public async Task DefaultAuthorizer_DeniesAnonymousUnlessAllowed()
    {
        var anonymous = new StreamAuthContext("anonymous", isAuthenticated: false);

        StreamBroker strict = CreateBroker();
        StreamSession s1 = strict.CreateSession(anonymous);
        var denied = await strict.SubscribeSessionAsync(s1.ConnId, anonymous, new[] { new TopicSubscribeItem("t") }, CancellationToken.None);
        Assert.False(Assert.Single(denied.Results).Allowed);

        StreamBroker relaxed = CreateBroker(o => o.AllowAnonymous = true);
        StreamSession s2 = relaxed.CreateSession(anonymous);
        var allowed = await relaxed.SubscribeSessionAsync(s2.ConnId, anonymous, new[] { new TopicSubscribeItem("t") }, CancellationToken.None);
        Assert.True(Assert.Single(allowed.Results).Allowed);
    }

    [Fact]
    public async Task Subscribe_WithCursor_ReplaysGapIntoSessionQueue()
    {
        StreamBroker broker = CreateBroker();
        StreamCursor initial = broker.GetTopicCursor("orders");
        for (int i = 0; i < 5; i++)
        {
            await broker.PublishAsync(new StreamPublishRequest("orders", StreamOp.Upsert, "k" + i, i + 1));
        }

        StreamSession session = broker.CreateSession(Alice);
        TopicSubscribeResult result = await SubscribeAsync(broker, session, "orders", initial.Epoch, 2);

        Assert.True(result.Replayed);
        Assert.False(result.ResyncRequired);
        Assert.Equal(5, result.Seq);
        Assert.Equal(new long[] { 3, 4, 5 }, Drain(session).Select(f => f.Envelope.Seq).ToArray());
        Assert.Equal(1, broker.Metrics.ReplayHits);

        // Live frames continue strictly after the replayed ones.
        await broker.PublishAsync(new StreamPublishRequest("orders", StreamOp.Signal));
        Assert.Equal(new long[] { 6 }, Drain(session).Select(f => f.Envelope.Seq).ToArray());
    }

    [Fact]
    public async Task Subscribe_WithCurrentCursor_IsUpToDateWithoutFrames()
    {
        StreamBroker broker = CreateBroker();
        await broker.PublishAsync(new StreamPublishRequest("orders", StreamOp.Signal));
        StreamCursor cursor = broker.GetTopicCursor("orders");

        StreamSession session = broker.CreateSession(Alice);
        TopicSubscribeResult result = await SubscribeAsync(broker, session, "orders", cursor.Epoch, cursor.Seq);

        Assert.False(result.Replayed);
        Assert.False(result.ResyncRequired);
        Assert.Empty(Drain(session));
    }

    [Fact]
    public async Task ResetTopicEpoch_NotifiesSubscribersAndForcesResyncOnStaleCursor()
    {
        StreamBroker broker = CreateBroker();
        StreamSession existing = broker.CreateSession(Alice);
        await SubscribeAsync(broker, existing, "orders");
        await broker.PublishAsync(new StreamPublishRequest("orders", StreamOp.Signal));
        StreamCursor stale = broker.GetTopicCursor("orders");
        Drain(existing);

        StreamCursor reset = broker.ResetTopicEpoch("orders", "epoch2");

        Assert.Equal(new StreamCursor("epoch2", 0), reset);
        SerializedStreamFrame notification = Assert.Single(Drain(existing));
        Assert.Equal(StreamOp.Resync, notification.Envelope.Op);
        Assert.Equal("epoch2", notification.Envelope.Epoch);
        Assert.Equal(1, broker.Metrics.ResyncTriggers);

        StreamSession late = broker.CreateSession(Alice);
        TopicSubscribeResult result = await SubscribeAsync(broker, late, "orders", stale.Epoch, stale.Seq);

        Assert.True(result.ResyncRequired);
        Assert.False(result.Replayed);
        Assert.Equal("epoch2", result.Epoch);
        Assert.Equal(0, result.Seq);
        SerializedStreamFrame resync = Assert.Single(Drain(late));
        Assert.Equal(StreamOp.Resync, resync.Envelope.Op);
        Assert.Equal(2, broker.Metrics.ResyncTriggers);

        StreamEnvelope next = await broker.PublishAsync(new StreamPublishRequest("orders", StreamOp.Signal));
        Assert.Equal(new StreamCursor("epoch2", 1), next.Cursor);
    }

    [Fact]
    public async Task Subscribe_GapLargerThanFreeQueue_FallsBackToResync()
    {
        StreamBroker broker = CreateBroker(o => o.SessionQueueCapacity = 2);
        StreamCursor initial = broker.GetTopicCursor("orders");
        for (int i = 0; i < 5; i++)
        {
            await broker.PublishAsync(new StreamPublishRequest("orders", StreamOp.Signal));
        }

        StreamSession session = broker.CreateSession(Alice);
        TopicSubscribeResult result = await SubscribeAsync(broker, session, "orders", initial.Epoch, 0);

        Assert.True(result.ResyncRequired);
        Assert.False(session.IsOverflowed);
        Assert.Equal(StreamOp.Resync, Assert.Single(Drain(session)).Envelope.Op);
    }

    [Fact]
    public async Task PublishAsync_RejectsInvalidTopicAndCancellation()
    {
        StreamBroker broker = CreateBroker();

        await Assert.ThrowsAsync<ArgumentException>(() => broker.PublishAsync(new StreamPublishRequest(new string('t', 201), StreamOp.Signal)));
        using var cts = new CancellationTokenSource();
        cts.Cancel();
        await Assert.ThrowsAsync<OperationCanceledException>(() => broker.PublishAsync(new StreamPublishRequest("t", StreamOp.Signal), cts.Token));
    }

    [Fact]
    public void Sessions_AreTrackedAndCounted()
    {
        StreamBroker broker = CreateBroker();
        StreamSession a = broker.CreateSession(Alice);
        StreamSession b = broker.CreateSession(Bob);

        Assert.NotEqual(a.ConnId, b.ConnId);
        Assert.Equal(32, a.ConnId.Length);
        Assert.Equal(2, broker.SessionCount);
        Assert.Equal(2, broker.Metrics.ActiveConnections);
        Assert.True(broker.TryGetSession(a.ConnId, out StreamSession? found));
        Assert.Same(a, found);

        broker.RemoveSession(a.ConnId);
        Assert.True(a.IsClosed);
        Assert.False(broker.TryGetSession(a.ConnId, out _));
        Assert.Equal(1, broker.Metrics.ActiveConnections);
    }

    [Fact]
    public void Options_ValidateRejectsOutOfRangeValues()
    {
        Assert.Throws<ArgumentException>(() => new StreamFlowServerOptions { RingBufferCapacity = 0 }.Validate());
        Assert.Throws<ArgumentException>(() => new StreamFlowServerOptions { SessionQueueCapacity = 0 }.Validate());
        Assert.Throws<ArgumentException>(() => new StreamFlowServerOptions { HeartbeatInterval = TimeSpan.Zero }.Validate());
        Assert.Throws<ArgumentException>(() => new StreamFlowServerOptions { TicketTtl = TimeSpan.Zero }.Validate());
        new StreamFlowServerOptions().Validate();
    }

    internal static StreamBroker CreateBroker(
        Action<StreamFlowServerOptions>? configure = null,
        IStreamSerializer? serializer = null,
        ITopicAuthorizer? authorizer = null)
    {
        var options = new StreamFlowServerOptions();
        configure?.Invoke(options);
        return new StreamBroker(options, serializer ?? new SseFrameSerializer(), authorizer ?? new DefaultTopicAuthorizer(options), new StreamFlowMetrics());
    }

    private static async Task<TopicSubscribeResult> SubscribeAsync(
        StreamBroker broker,
        StreamSession session,
        string topic,
        string? sinceEpoch = null,
        long? sinceSeq = null)
    {
        var (status, results) = await broker.SubscribeSessionAsync(
            session.ConnId,
            session.Auth,
            new[] { new TopicSubscribeItem(topic, sinceEpoch, sinceSeq) },
            CancellationToken.None);
        Assert.Equal(SubscribeStatus.Ok, status);
        return Assert.Single(results);
    }

    private static List<SerializedStreamFrame> Drain(StreamSession session)
    {
        var frames = new List<SerializedStreamFrame>();
        while (session.Reader.TryRead(out SerializedStreamFrame? frame))
        {
            frames.Add(frame);
        }

        return frames;
    }

    private sealed class DenyTopicAuthorizer : ITopicAuthorizer
    {
        private readonly string _denied;

        public DenyTopicAuthorizer(string denied) => _denied = denied;

        public Task<bool> CanSubscribeAsync(StreamAuthContext context, string topic, CancellationToken ct = default) =>
            Task.FromResult(!string.Equals(topic, _denied, StringComparison.Ordinal));
    }
}
