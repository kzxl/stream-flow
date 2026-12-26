using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using StreamFlow.Abstractions;
using StreamFlow.Client;
using StreamFlow.UnitTests.Infrastructure;
using Xunit;

namespace StreamFlow.UnitTests.Server;

/// <summary>
/// Full in-memory round trip: <c>TestServer</c> + <c>MapStreamFlow()</c> + real <see cref="SseStreamClient"/>.
/// </summary>
public sealed class EndToEndClientTests
{
    private const string Topic = "orders";

    [Fact]
    public async Task Client_ConnectsSubscribesReceivesReconnectsWithReplayAndHandlesResync()
    {
        await using StreamFlowTestHost host = await StreamFlowTestHost.StartAsync();

        // The token provider is awaited before every HTTP request; closing the gate holds reconnects back deterministically.
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        gate.SetResult();
        TaskCompletionSource currentGate = gate;

        var envelopes = Channel.CreateUnbounded<StreamEnvelope>();
        var resyncTopics = new ConcurrentQueue<string>();
        var errors = new ConcurrentQueue<Exception>();

        var options = new StreamClientOptions
        {
            BaseUri = host.Server.BaseAddress,
            HttpMessageHandler = host.Server.CreateHandler(),
            AccessTokenProvider = async _ =>
            {
                await Volatile.Read(ref currentGate).Task;
                return "alice";
            },
            HeartbeatTimeout = TimeSpan.FromSeconds(30),
            InitialReconnectDelay = TimeSpan.FromMilliseconds(20),
            MaxReconnectDelay = TimeSpan.FromMilliseconds(200),
        };

        using var client = new SseStreamClient(options)
        {
            OnEnvelope = e => envelopes.Writer.TryWrite(e),
            OnResyncRequired = resyncTopics.Enqueue,
            OnError = errors.Enqueue,
        };

        // 1. Handshake.
        using (var connectCts = new CancellationTokenSource(TestWait.Default))
        {
            await client.ConnectAsync(connectCts.Token);
        }

        Assert.Equal(StreamConnectionState.Connected, client.State);
        string firstConnId = client.ConnId!;
        Assert.False(string.IsNullOrEmpty(firstConnId));
        Assert.True(host.Broker.TryGetSession(firstConnId, out _));

        // 2. Dynamic subscription.
        IReadOnlyList<TopicSubscribeResult> results = await client.SubscribeAsync(new[] { Topic });
        TopicSubscribeResult subscribed = Assert.Single(results);
        Assert.True(subscribed.Allowed);
        string epoch = host.Broker.GetTopicCursor(Topic).Epoch;
        Assert.Equal(new StreamCursor(epoch, 0), client.GetCursor(Topic));

        // 3. Live events end-to-end.
        for (int i = 1; i <= 3; i++)
        {
            await host.Broker.PublishAsync(new StreamPublishRequest(Topic, StreamOp.Upsert, "k" + i, i, payloadJson: "{\"n\":" + i + "}"));
        }

        List<StreamEnvelope> live = await ReceiveAsync(envelopes.Reader, 3);
        Assert.Equal(new long[] { 1, 2, 3 }, live.Select(e => e.Seq).ToArray());
        Assert.Equal(new[] { "{\"n\":1}", "{\"n\":2}", "{\"n\":3}" }, live.Select(e => e.PayloadJson).ToArray());
        Assert.All(live, e => Assert.Equal(StreamOp.Upsert, e.Op));
        Assert.Equal(new StreamCursor(epoch, 3), client.GetCursor(Topic));

        // 4. Server drops the connection; events published while disconnected must be replayed on reconnect.
        TaskCompletionSource closedGate = new(TaskCreationOptions.RunContinuationsAsynchronously);
        Volatile.Write(ref currentGate, closedGate);
        long replayHitsBefore = host.Metrics.ReplayHits;

        Assert.True(host.Broker.RemoveSession(firstConnId));
        await TestWait.UntilAsync(() => client.State != StreamConnectionState.Connected, "client notices the dropped stream");

        for (int i = 4; i <= 6; i++)
        {
            await host.Broker.PublishAsync(new StreamPublishRequest(Topic, StreamOp.Upsert, "k" + i, i, payloadJson: "{\"n\":" + i + "}"));
        }

        closedGate.SetResult();
        await TestWait.UntilAsync(
            () => client.State == StreamConnectionState.Connected && client.ConnId is not null && client.ConnId != firstConnId,
            "client reconnects with a new connection id");

        List<StreamEnvelope> replayed = await ReceiveAsync(envelopes.Reader, 3);
        Assert.Equal(new long[] { 4, 5, 6 }, replayed.Select(e => e.Seq).ToArray());
        Assert.Equal(replayHitsBefore + 1, host.Metrics.ReplayHits);
        Assert.Equal(new StreamCursor(epoch, 6), client.GetCursor(Topic));

        // Live delivery continues on the new connection without duplicates.
        await host.Broker.PublishAsync(new StreamPublishRequest(Topic, StreamOp.Delete, "k1", 7));
        StreamEnvelope afterReconnect = Assert.Single(await ReceiveAsync(envelopes.Reader, 1));
        Assert.Equal(7, afterReconnect.Seq);
        Assert.Equal(StreamOp.Delete, afterReconnect.Op);

        // 5. Epoch reset -> resync instruction reaches the client.
        host.Broker.ResetTopicEpoch(Topic, "epoch2");
        StreamEnvelope resync = Assert.Single(await ReceiveAsync(envelopes.Reader, 1));
        Assert.Equal(StreamOp.Resync, resync.Op);
        Assert.Equal("epoch2", resync.Epoch);
        await TestWait.UntilAsync(() => resyncTopics.Contains(Topic), "OnResyncRequired fires");
        Assert.Equal(new StreamCursor("epoch2", 0), client.GetCursor(Topic));

        // Exactly-once: no extra frames arrived.
        Assert.False(envelopes.Reader.TryRead(out _));
        Assert.DoesNotContain(errors, e => e is FormatException);
    }

    [Fact]
    public async Task Client_SubscribeBeforeConnect_Throws_AndUnauthorizedConnectFails()
    {
        await using StreamFlowTestHost host = await StreamFlowTestHost.StartAsync();
        var options = new StreamClientOptions
        {
            BaseUri = host.Server.BaseAddress,
            HttpMessageHandler = host.Server.CreateHandler(),
            AutoReconnect = false,
        };

        using var client = new SseStreamClient(options);

        await Assert.ThrowsAsync<InvalidOperationException>(() => client.SubscribeAsync(new[] { Topic }));

        using var cts = new CancellationTokenSource(TestWait.Default);
        StreamFlowHttpException error = await Assert.ThrowsAsync<StreamFlowHttpException>(() => client.ConnectAsync(cts.Token));
        Assert.Equal(System.Net.HttpStatusCode.Unauthorized, error.ResponseStatusCode);
    }

    [Fact]
    public void BuildStreamUri_EncodesTopicsAndCursors()
    {
        var topics = new[]
        {
            new KeyValuePair<string, StreamCursor?>("orders", new StreamCursor("ep", 5)),
            new KeyValuePair<string, StreamCursor?>("a b", null),
        };

        Uri uri = SseStreamClient.BuildStreamUri(new Uri("http://host/app/"), "/rt", "/stream", topics);

        Assert.Equal("/app/rt/stream", uri.AbsolutePath);
        Assert.Equal("?topics=orders,a b&cursors=orders|ep|5", Uri.UnescapeDataString(uri.Query));
        Assert.DoesNotContain(" ", uri.AbsoluteUri, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(0, 0.0, 125)]
    [InlineData(0, 1.0, 250)]
    [InlineData(2, 1.0, 1000)]
    [InlineData(10, 1.0, 15000)]
    [InlineData(10, 0.0, 7500)]
    public void ComputeReconnectDelay_ExponentialWithEqualJitter(int attempt, double jitter, double expectedMs)
    {
        TimeSpan delay = SseStreamClient.ComputeReconnectDelay(attempt, TimeSpan.FromMilliseconds(250), TimeSpan.FromSeconds(15), jitter);

        Assert.Equal(expectedMs, delay.TotalMilliseconds, 3);
    }

    private static async Task<List<StreamEnvelope>> ReceiveAsync(ChannelReader<StreamEnvelope> reader, int count)
    {
        using var cts = new CancellationTokenSource(TestWait.Default);
        var list = new List<StreamEnvelope>(count);
        while (list.Count < count)
        {
            list.Add(await reader.ReadAsync(cts.Token));
        }

        return list;
    }
}
