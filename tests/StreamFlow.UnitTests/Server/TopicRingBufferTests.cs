using System;
using System.Linq;
using StreamFlow.Abstractions;
using StreamFlow.Server;
using Xunit;

namespace StreamFlow.UnitTests.Server;

public sealed class TopicRingBufferTests
{
    private readonly SseFrameSerializer _serializer = new();

    [Fact]
    public void Append_AssignsMonotonicSequenceAndKeepsEpoch()
    {
        var buffer = new TopicRingBuffer("orders", 8, "ep1");

        for (int i = 1; i <= 5; i++)
        {
            SerializedStreamFrame frame = buffer.Append(Request(i), _serializer);
            Assert.Equal(i, frame.Envelope.Seq);
            Assert.Equal("ep1", frame.Envelope.Epoch);
            Assert.Equal("orders", frame.Envelope.Topic);
        }

        Assert.Equal(5, buffer.Seq);
        Assert.Equal(1, buffer.OldestSeq);
        Assert.Equal(new StreamCursor("ep1", 5), buffer.CurrentCursor);
    }

    [Fact]
    public void NewBuffer_GeneratesRandom12CharEpoch()
    {
        var a = new TopicRingBuffer("t", 4);
        var b = new TopicRingBuffer("t", 4);

        Assert.Equal(12, a.Epoch.Length);
        Assert.NotEqual(a.Epoch, b.Epoch);
        Assert.Equal(0, a.Seq);
    }

    [Fact]
    public void Replay_SameCursor_IsUpToDate()
    {
        TopicRingBuffer buffer = Filled(capacity: 8, count: 3);

        ReplayResult result = buffer.TryReplay("ep1", 3);

        Assert.Equal(ReplayStatus.UpToDate, result.Status);
        Assert.Empty(result.Frames);
        Assert.Equal(new StreamCursor("ep1", 3), result.CurrentCursor);
    }

    [Fact]
    public void Replay_EmptyBufferAtZero_IsUpToDate()
    {
        var buffer = new TopicRingBuffer("orders", 4, "ep1");

        Assert.Equal(ReplayStatus.UpToDate, buffer.TryReplay("ep1", 0).Status);
    }

    [Fact]
    public void Replay_Gap_ReturnsExactMissingFramesInOrder()
    {
        TopicRingBuffer buffer = Filled(capacity: 8, count: 6);

        ReplayResult result = buffer.TryReplay("ep1", 2);

        Assert.Equal(ReplayStatus.Replayed, result.Status);
        Assert.Equal(new long[] { 3, 4, 5, 6 }, result.Frames.Select(f => f.Envelope.Seq).ToArray());
        Assert.Equal(new[] { "k3", "k4", "k5", "k6" }, result.Frames.Select(f => f.Envelope.Key).ToArray());
    }

    [Fact]
    public void Replay_ReturnsSameFrameInstancesAsAppend()
    {
        var buffer = new TopicRingBuffer("orders", 4, "ep1");
        SerializedStreamFrame appended = buffer.Append(Request(1), _serializer);

        ReplayResult result = buffer.TryReplay("ep1", 0);

        Assert.Same(appended, Assert.Single(result.Frames));
        Assert.Same(appended.SseBytes, result.Frames[0].SseBytes);
    }

    [Fact]
    public void Wraparound_EvictsOldest_AndRequiresResyncForEvictedGap()
    {
        TopicRingBuffer buffer = Filled(capacity: 4, count: 10);

        Assert.Equal(10, buffer.Seq);
        Assert.Equal(7, buffer.OldestSeq);

        ReplayResult stillBuffered = buffer.TryReplay("ep1", 6);
        Assert.Equal(ReplayStatus.Replayed, stillBuffered.Status);
        Assert.Equal(new long[] { 7, 8, 9, 10 }, stillBuffered.Frames.Select(f => f.Envelope.Seq).ToArray());

        ReplayResult evicted = buffer.TryReplay("ep1", 5);
        Assert.Equal(ReplayStatus.RequireResync, evicted.Status);
        Assert.Empty(evicted.Frames);
        Assert.Equal(new StreamCursor("ep1", 10), evicted.CurrentCursor);

        Assert.Equal(ReplayStatus.RequireResync, buffer.TryReplay("ep1", 0).Status);
    }

    [Fact]
    public void Replay_EpochMismatch_RequiresResync()
    {
        TopicRingBuffer buffer = Filled(capacity: 8, count: 3);

        Assert.Equal(ReplayStatus.RequireResync, buffer.TryReplay("other", 1).Status);
        Assert.Equal(ReplayStatus.RequireResync, buffer.TryReplay(null, 1).Status);
        Assert.Equal(ReplayStatus.RequireResync, buffer.TryReplay("EP1", 3).Status);
    }

    [Fact]
    public void Replay_ClientAhead_RequiresResync()
    {
        TopicRingBuffer buffer = Filled(capacity: 8, count: 3);

        ReplayResult result = buffer.TryReplay("ep1", 4);

        Assert.Equal(ReplayStatus.RequireResync, result.Status);
        Assert.Equal(ReplayStatus.RequireResync, buffer.TryReplay("ep1", -1).Status);
    }

    [Fact]
    public void Append_RejectsMismatchedTopic()
    {
        var buffer = new TopicRingBuffer("orders", 4, "ep1");

        Assert.Throws<ArgumentException>(() => buffer.Append(new StreamPublishRequest("other", StreamOp.Signal), _serializer));
        Assert.Equal(0, buffer.Seq);
    }

    [Theory]
    [InlineData("has space")]
    [InlineData("colon:x")]
    [InlineData("")]
    public void Constructor_RejectsInvalidEpoch(string epoch)
    {
        Assert.Throws<ArgumentException>(() => new TopicRingBuffer("t", 4, epoch));
    }

    [Fact]
    public void Constructor_RejectsInvalidArguments()
    {
        Assert.Throws<ArgumentException>(() => new TopicRingBuffer(" ", 4));
        Assert.Throws<ArgumentOutOfRangeException>(() => new TopicRingBuffer("t", 0));
    }

    private TopicRingBuffer Filled(int capacity, int count)
    {
        var buffer = new TopicRingBuffer("orders", capacity, "ep1");
        for (int i = 1; i <= count; i++)
        {
            buffer.Append(Request(i), _serializer);
        }

        return buffer;
    }

    private static StreamPublishRequest Request(int i) =>
        new("orders", StreamOp.Upsert, "k" + i, i, payloadJson: "{\"i\":" + i + "}");
}
