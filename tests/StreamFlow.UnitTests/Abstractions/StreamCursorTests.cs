using System;
using StreamFlow.Abstractions;
using Xunit;

namespace StreamFlow.UnitTests.Abstractions;

public sealed class StreamCursorTests
{
    [Fact]
    public void ToWireId_FormatsEpochColonSeq()
    {
        var cursor = new StreamCursor("a1b2c3", 42);

        Assert.Equal("a1b2c3:42", cursor.ToWireId());
        Assert.Equal("a1b2c3:42", cursor.ToString());
    }

    [Theory]
    [InlineData("ep:0", "ep", 0L)]
    [InlineData("ep:9223372036854775807", "ep", long.MaxValue)]
    [InlineData("  ep : 17 ", "ep", 17L)]
    [InlineData("node:a:5", "node:a", 5L)]
    public void TryParse_ValidInputs(string text, string epoch, long seq)
    {
        Assert.True(StreamCursor.TryParse(text, out StreamCursor cursor));
        Assert.Equal(epoch, cursor.Epoch);
        Assert.Equal(seq, cursor.Seq);
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("   ")]
    [InlineData("noseparator")]
    [InlineData(":5")]
    [InlineData("ep:")]
    [InlineData("ep:-1")]
    [InlineData("ep:+1")]
    [InlineData("ep:1.5")]
    [InlineData("ep:abc")]
    [InlineData("ep:99999999999999999999")]
    [InlineData("  :5")]
    public void TryParse_InvalidInputs_ReturnFalse(string? text)
    {
        Assert.False(StreamCursor.TryParse(text, out StreamCursor cursor));
        Assert.Equal(default, cursor);
    }

    [Fact]
    public void RoundTrip_ToWireId_TryParse()
    {
        var original = new StreamCursor("epoch_1-x", 123456789);

        Assert.True(StreamCursor.TryParse(original.ToWireId(), out StreamCursor parsed));
        Assert.Equal(original, parsed);
    }

    [Fact]
    public void Equality_IsOrdinalOnEpochAndSeq()
    {
        var a = new StreamCursor("ep", 1);
        var b = new StreamCursor("ep", 1);
        var differentSeq = new StreamCursor("ep", 2);
        var differentCase = new StreamCursor("EP", 1);

        Assert.True(a == b);
        Assert.False(a != b);
        Assert.True(a.Equals((object)b));
        Assert.Equal(a.GetHashCode(), b.GetHashCode());
        Assert.NotEqual(a, differentSeq);
        Assert.NotEqual(a, differentCase);
        Assert.True(a != differentSeq);
        Assert.False(a.Equals("ep:1"));
    }

    [Fact]
    public void Constructor_RejectsInvalidArguments()
    {
        Assert.Throws<ArgumentException>(() => new StreamCursor("", 1));
        Assert.Throws<ArgumentException>(() => new StreamCursor(null!, 1));
        Assert.Throws<ArgumentOutOfRangeException>(() => new StreamCursor("ep", -1));
    }

    [Theory]
    [InlineData(StreamOp.Signal, "signal")]
    [InlineData(StreamOp.Upsert, "upsert")]
    [InlineData(StreamOp.Patch, "patch")]
    [InlineData(StreamOp.Delete, "delete")]
    [InlineData(StreamOp.Resync, "resync")]
    public void FrameConstants_EventNamesRoundTrip(StreamOp op, string name)
    {
        Assert.Equal(name, StreamFrameConstants.ToEventName(op));
        Assert.True(StreamFrameConstants.TryParseOp(name, out StreamOp parsed));
        Assert.Equal(op, parsed);
    }

    [Fact]
    public void FrameConstants_UnknownOpIsRejected()
    {
        Assert.False(StreamFrameConstants.TryParseOp("bogus", out _));
        Assert.False(StreamFrameConstants.TryParseOp(null, out _));
        Assert.True(StreamFrameConstants.TryParseOp("heartbeat", out StreamOp hb));
        Assert.Equal(StreamOp.Heartbeat, hb);
    }
}
