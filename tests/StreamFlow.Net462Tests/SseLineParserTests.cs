using System.Collections.Generic;
using System.Text;
using StreamFlow.Client;
using Xunit;

namespace StreamFlow.Net462Tests;

public sealed class SseLineParserTests
{
    private readonly List<SseEvent> _events = new List<SseEvent>();
    private readonly List<string> _comments = new List<string>();
    private readonly SseLineParser _parser;

    public SseLineParserTests()
    {
        _parser = new SseLineParser(_events.Add, _comments.Add);
    }

    [Fact]
    public void FullFrame_IsDispatched()
    {
        Feed("id: ep:7\nevent: upsert\ndata: {\"a\":1}\n\n");

        SseEvent evt = Assert.Single(_events);
        Assert.Equal("ep:7", evt.Id);
        Assert.Equal("upsert", evt.EventType);
        Assert.Equal("{\"a\":1}", evt.Data);
    }

    [Fact]
    public void FrameSplitAtEveryByte_IsReassembled()
    {
        byte[] bytes = Encoding.UTF8.GetBytes("id: ep:1\nevent: patch\ndata: {\"t\":\"Tiếng Việt \uD83D\uDE00\"}\n\n");

        for (int i = 0; i < bytes.Length; i++)
        {
            _parser.Feed(bytes, i, 1);
        }

        SseEvent evt = Assert.Single(_events);
        Assert.Equal("patch", evt.EventType);
        Assert.Equal("{\"t\":\"Tiếng Việt \uD83D\uDE00\"}", evt.Data);
    }

    [Fact]
    public void CrLfLineEndings_IncludingCrLfSplitAcrossChunks()
    {
        Feed("event: delete\r");
        Feed("\ndata: x\r\n");
        Feed("\r");
        Feed("\n");
        Feed("data: y\r\r");

        Assert.Equal(2, _events.Count);
        Assert.Equal("delete", _events[0].EventType);
        Assert.Equal("x", _events[0].Data);
        Assert.Equal("message", _events[1].EventType);
        Assert.Equal("y", _events[1].Data);
    }

    [Fact]
    public void MultiLineData_IsJoinedWithNewline()
    {
        Feed("data: line1\ndata: line2\ndata:line3\ndata\n\n");

        Assert.Equal("line1\nline2\nline3\n", Assert.Single(_events).Data);
    }

    [Fact]
    public void PingHeartbeat_IsCommentNotEvent()
    {
        Feed(":ping\n\n: spaced comment\n\n");

        Assert.Empty(_events);
        Assert.Equal(new[] { "ping", "spaced comment" }, _comments.ToArray());
    }

    [Fact]
    public void LastEventId_PersistsAcrossEventsUntilChanged()
    {
        Feed("id: ep:1\ndata: a\n\n");
        Feed("data: b\n\n");
        Feed("id: ep:2\ndata: c\n\n");
        Feed("id\ndata: d\n\n");

        Assert.Equal(new[] { "ep:1", "ep:1", "ep:2", null }, new[] { _events[0].Id, _events[1].Id, _events[2].Id, _events[3].Id });
        Assert.Equal(string.Empty, _parser.LastEventId);
    }

    [Fact]
    public void IdWithNullCharacter_IsIgnored()
    {
        Feed("id: ok\ndata: a\n\nid: bad\0id\ndata: b\n\n");

        Assert.Equal("ok", _events[1].Id);
    }

    [Fact]
    public void EventWithoutData_IsNotDispatched_AndEventTypeResets()
    {
        Feed("event: upsert\n\ndata: x\n\n");

        Assert.Equal("message", Assert.Single(_events).EventType);
    }

    [Fact]
    public void Retry_AndBom_AreHandled()
    {
        Feed("\uFEFFretry: 3000\ndata: x\n\nretry: abc\n");

        Assert.Equal(3000L, _parser.RetryMilliseconds);
        Assert.Equal("x", Assert.Single(_events).Data);
    }

    [Fact]
    public void Reset_DiscardsPartialEventButKeepsLastEventId()
    {
        Feed("id: ep:9\ndata: complete\n\ndata: partial");
        _parser.Reset();
        Feed("\n\n");

        Assert.Single(_events);
        Assert.Equal("ep:9", _parser.LastEventId);
    }

    private void Feed(string text)
    {
        byte[] bytes = Encoding.UTF8.GetBytes(text);
        _parser.Feed(bytes, 0, bytes.Length);
    }
}
