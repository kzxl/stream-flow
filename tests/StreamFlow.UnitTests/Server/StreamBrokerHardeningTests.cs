using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using StreamFlow.Abstractions;
using StreamFlow.Server;
using Xunit;

namespace StreamFlow.UnitTests.Server;

public sealed class StreamBrokerHardeningTests
{
    private static readonly StreamAuthContext Alice = new("alice", isAuthenticated: true);

    [Fact]
    public async Task CowFanout_ConcurrentSubscribeUnsubscribePublish_LeaksNoSubscribersAndThrowsNothing()
    {
        StreamBroker broker = StreamBrokerTests.CreateBroker(o => o.SessionQueueCapacity = 100_000);
        string[] topics = Enumerable.Range(0, 8).Select(i => "t" + i).ToArray();
        StreamSession[] sessions = Enumerable.Range(0, 8).Select(_ => broker.CreateSession(Alice)).ToArray();
        var errors = new ConcurrentQueue<Exception>();
        const int Iterations = 400;

        async Task Churn(StreamSession session, int seed)
        {
            var random = new Random(seed);
            for (int iter = 0; iter < Iterations; iter++)
            {
                try
                {
                    string topic = topics[random.Next(topics.Length)];
                    if (random.Next(2) == 0)
                    {
                        await broker.SubscribeSessionAsync(session.ConnId, Alice, new[] { new TopicSubscribeItem(topic) }, CancellationToken.None);
                    }
                    else
                    {
                        await broker.UnsubscribeSessionAsync(session.ConnId, Alice, new[] { topic }, CancellationToken.None);
                    }

                    while (session.Reader.TryRead(out _))
                    {
                    }
                }
                catch (Exception ex)
                {
                    errors.Enqueue(ex);
                }
            }
        }

        async Task Publish(int seed)
        {
            var random = new Random(seed);
            for (int iter = 0; iter < Iterations; iter++)
            {
                try
                {
                    await broker.PublishAsync(new StreamPublishRequest(topics[random.Next(topics.Length)], StreamOp.Signal));
                }
                catch (Exception ex)
                {
                    errors.Enqueue(ex);
                }
            }
        }

        var workers = new List<Task>();
        for (int i = 0; i < sessions.Length; i++)
        {
            StreamSession session = sessions[i];
            int seed = i;
            workers.Add(Task.Factory.StartNew(() => Churn(session, seed), CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default).Unwrap());
        }

        for (int i = 0; i < 2; i++)
        {
            int seed = 1000 + i;
            workers.Add(Task.Factory.StartNew(() => Publish(seed), CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default).Unwrap());
        }

        await Task.WhenAll(workers);
        Assert.Empty(errors);

        // Broker-side subscriber arrays must agree exactly with each session's own topic set.
        foreach (string topic in topics)
        {
            int expected = sessions.Count(s => s.IsSubscribed(topic));
            Assert.Equal(expected, broker.GetSubscriberCount(topic));
        }

        // Unsubscribing every session from every topic must leave zero subscribers.
        foreach (StreamSession session in sessions)
        {
            Assert.Equal(SubscribeStatus.Ok, await broker.UnsubscribeSessionAsync(session.ConnId, Alice, topics, CancellationToken.None));
            Assert.Equal(0, session.TopicCount);
        }

        Assert.All(topics, t => Assert.Equal(0, broker.GetSubscriberCount(t)));
    }

    [Fact]
    public async Task ConcurrentRemoveSessionAndSubscribe_NeverLeavesSubscriber()
    {
        StreamBroker broker = StreamBrokerTests.CreateBroker();
        for (int i = 0; i < 200; i++)
        {
            StreamSession session = broker.CreateSession(Alice);
            Task subscribe = Task.Run(() => broker.SubscribeSessionAsync(session.ConnId, Alice, new[] { new TopicSubscribeItem("orders") }, CancellationToken.None));
            Task remove = Task.Run(() => broker.RemoveSession(session.ConnId));
            await Task.WhenAll(subscribe, remove);
            Assert.Equal(0, broker.GetSubscriberCount("orders"));
        }
    }

    [Fact]
    public async Task MaxTopicsPerSession_DeniesNewTopicsBeyondCap()
    {
        StreamBroker broker = StreamBrokerTests.CreateBroker(o => o.MaxTopicsPerSession = 2);
        StreamSession session = broker.CreateSession(Alice);

        var (_, results) = await broker.SubscribeSessionAsync(
            session.ConnId,
            Alice,
            new[] { new TopicSubscribeItem("a"), new TopicSubscribeItem("b"), new TopicSubscribeItem("c"), new TopicSubscribeItem("a") },
            CancellationToken.None);

        Assert.True(results[0].Allowed);
        Assert.True(results[1].Allowed);
        Assert.False(results[2].Allowed);
        Assert.Equal(StreamBroker.SessionTopicLimitReason, results[2].DenyReason);
        Assert.True(results[3].Allowed); // re-subscribing an existing topic is not a new topic
        Assert.Equal(2, session.TopicCount);
        Assert.Equal(2, broker.TopicCount); // the denied topic was never created

        await broker.UnsubscribeSessionAsync(session.ConnId, Alice, new[] { "a" }, CancellationToken.None);
        var (_, retry) = await broker.SubscribeSessionAsync(session.ConnId, Alice, new[] { new TopicSubscribeItem("c") }, CancellationToken.None);
        Assert.True(Assert.Single(retry).Allowed);
    }

    [Fact]
    public async Task MaxTotalTopics_DeniesSubscribeAndThrowsOnPublishBeyondCap()
    {
        StreamBroker broker = StreamBrokerTests.CreateBroker(o => o.MaxTotalTopics = 2);
        StreamSession session = broker.CreateSession(Alice);

        await broker.PublishAsync(new StreamPublishRequest("a", StreamOp.Signal));
        await broker.PublishAsync(new StreamPublishRequest("b", StreamOp.Signal));

        var (_, results) = await broker.SubscribeSessionAsync(
            session.ConnId,
            Alice,
            new[] { new TopicSubscribeItem("a"), new TopicSubscribeItem("c") },
            CancellationToken.None);
        Assert.True(results[0].Allowed);
        Assert.False(results[1].Allowed);
        Assert.Equal(StreamBroker.BrokerTopicLimitReason, results[1].DenyReason);
        Assert.False(session.IsSubscribed("c"));

        await Assert.ThrowsAsync<InvalidOperationException>(() => broker.PublishAsync(new StreamPublishRequest("c", StreamOp.Signal)));
        Assert.Throws<InvalidOperationException>(() => broker.ResetTopicEpoch("c"));

        // Existing topics keep working.
        StreamEnvelope next = await broker.PublishAsync(new StreamPublishRequest("a", StreamOp.Signal));
        Assert.Equal(2, next.Seq);
        Assert.Equal(2, broker.TopicCount);
    }

    [Fact]
    public async Task MaxTotalTopics_ConcurrentCreatesCannotExceedCap()
    {
        StreamBroker broker = StreamBrokerTests.CreateBroker(o => o.MaxTotalTopics = 10);
        int failures = 0;

        await Task.WhenAll(Enumerable.Range(0, 100).Select(i => Task.Run(async () =>
        {
            try
            {
                await broker.PublishAsync(new StreamPublishRequest("topic-" + i, StreamOp.Signal));
            }
            catch (InvalidOperationException)
            {
                Interlocked.Increment(ref failures);
            }
        })));

        Assert.Equal(10, broker.TopicCount);
        Assert.Equal(90, failures);
    }

    [Fact]
    public async Task EmptyTopic_IsEvictedOnUnsubscribeAndRemoveSession()
    {
        StreamBroker broker = StreamBrokerTests.CreateBroker();
        StreamSession session = broker.CreateSession(Alice);

        for (int i = 0; i < 100; i++)
        {
            string topic = "probe-" + i;
            await broker.SubscribeSessionAsync(session.ConnId, Alice, new[] { new TopicSubscribeItem(topic) }, CancellationToken.None);
            await broker.UnsubscribeSessionAsync(session.ConnId, Alice, new[] { topic }, CancellationToken.None);
        }

        Assert.Equal(0, broker.TopicCount);

        await broker.SubscribeSessionAsync(session.ConnId, Alice, new[] { new TopicSubscribeItem("x"), new TopicSubscribeItem("y") }, CancellationToken.None);
        Assert.Equal(2, broker.TopicCount);
        broker.RemoveSession(session.ConnId);
        Assert.Equal(0, broker.TopicCount);
    }

    [Fact]
    public async Task PublishedTopic_IsRetainedAfterLastUnsubscribe()
    {
        StreamBroker broker = StreamBrokerTests.CreateBroker();
        StreamSession session = broker.CreateSession(Alice);
        await broker.SubscribeSessionAsync(session.ConnId, Alice, new[] { new TopicSubscribeItem("orders") }, CancellationToken.None);
        await broker.PublishAsync(new StreamPublishRequest("orders", StreamOp.Signal));
        StreamCursor before = broker.GetTopicCursor("orders");

        await broker.UnsubscribeSessionAsync(session.ConnId, Alice, new[] { "orders" }, CancellationToken.None);

        Assert.Equal(0, broker.PruneIdleTopics());
        Assert.Equal(before, broker.GetTopicCursor("orders"));
    }

    [Fact]
    public async Task PruneIdleTopics_RemovesOnlyEmptyUnsubscribedTopics()
    {
        StreamBroker broker = StreamBrokerTests.CreateBroker();
        broker.GetTopicCursor("empty-1");
        broker.GetTopicCursor("empty-2");
        await broker.PublishAsync(new StreamPublishRequest("busy", StreamOp.Signal));
        Assert.Equal(3, broker.TopicCount);

        Assert.Equal(2, broker.PruneIdleTopics());
        Assert.Equal(1, broker.TopicCount);
        Assert.Equal(0, broker.PruneIdleTopics());
    }

    [Fact]
    public async Task Publish_AfterEviction_RecreatesTopicAndDelivers()
    {
        StreamBroker broker = StreamBrokerTests.CreateBroker();
        broker.GetTopicCursor("orders");
        broker.PruneIdleTopics();

        StreamSession session = broker.CreateSession(Alice);
        await broker.SubscribeSessionAsync(session.ConnId, Alice, new[] { new TopicSubscribeItem("orders") }, CancellationToken.None);
        StreamEnvelope published = await broker.PublishAsync(new StreamPublishRequest("orders", StreamOp.Signal));

        Assert.Equal(1, published.Seq);
        Assert.True(session.Reader.TryRead(out SerializedStreamFrame? frame));
        Assert.Same(published, frame!.Envelope);
    }

    [Fact]
    public void Options_ValidateRejectsOutOfRangeHardeningValues()
    {
        Assert.Throws<ArgumentException>(() => new StreamFlowServerOptions { MaxTopicsPerSession = 0 }.Validate());
        Assert.Throws<ArgumentException>(() => new StreamFlowServerOptions { MaxTotalTopics = 0 }.Validate());
        Assert.Throws<ArgumentException>(() => new StreamFlowServerOptions { TicketRateLimitPerMinute = -1 }.Validate());
        Assert.Throws<ArgumentException>(() => new StreamFlowServerOptions { TicketRateLimitBurst = 0 }.Validate());
        Assert.Throws<ArgumentException>(() => new StreamFlowServerOptions { SubsRateLimitPerMinute = -1 }.Validate());
        Assert.Throws<ArgumentException>(() => new StreamFlowServerOptions { SubsRateLimitBurst = 0 }.Validate());
        Assert.Throws<ArgumentException>(() => new StreamFlowServerOptions { MaxFlushBatchFrames = 0 }.Validate());
        Assert.Throws<ArgumentException>(() => new StreamFlowServerOptions { MaxFlushBatchBytes = 0 }.Validate());
        new StreamFlowServerOptions { TicketRateLimitPerMinute = 0, SubsRateLimitPerMinute = 0 }.Validate();

        var defaults = new StreamFlowServerOptions();
        Assert.Equal(256, defaults.MaxTopicsPerSession);
        Assert.Equal(10_000, defaults.MaxTotalTopics);
        Assert.Equal(60, defaults.TicketRateLimitPerMinute);
        Assert.Equal(20, defaults.TicketRateLimitBurst);
        Assert.Equal(120, defaults.SubsRateLimitPerMinute);
        Assert.Equal(30, defaults.SubsRateLimitBurst);
        Assert.Equal(64, defaults.MaxFlushBatchFrames);
        Assert.Equal(65_536, defaults.MaxFlushBatchBytes);
    }
}
