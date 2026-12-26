using System;
using System.Collections.Generic;
using System.Text;
using System.Text.Json;
using StreamFlow.Abstractions;
using StreamFlow.Client;
using StreamFlow.Server;
using StreamFlow.UnitTests.Infrastructure;
using Xunit;

namespace StreamFlow.UnitTests.Abstractions;

public sealed class SseFrameSerializerTests
{
    private readonly SseFrameSerializer _serializer = new();

    [Fact]
    public void SerializeSseFrame_ProducesExactWireFormat()
    {
        StreamEnvelope envelope = Envelopes.Create(StreamOp.Upsert, key: "k1", version: 3, origin: "o1", payload: "{\"a\":1}", seq: 7);

        string frame = Encoding.UTF8.GetString(_serializer.SerializeSseFrame(envelope));

        Assert.Equal(
            "id: ep1:7\n" +
            "event: upsert\n" +
            "data: {\"topic\":\"orders\",\"epoch\":\"ep1\",\"seq\":7,\"op\":\"upsert\",\"key\":\"k1\",\"ver\":3,\"origin\":\"o1\"," +
            "\"ts\":\"2026-01-02T03:04:05+00:00\",\"payload\":{\"a\":1}}\n\n",
            frame);
    }

    [Fact]
    public void SerializeSseFrame_OmitsNullKeyOriginAndPayload()
    {
        StreamEnvelope envelope = Envelopes.Create(StreamOp.Signal, key: null, version: 0, origin: null, payload: null, seq: 1);

        string frame = Encoding.UTF8.GetString(_serializer.SerializeSseFrame(envelope));

        Assert.Equal(
            "id: ep1:1\nevent: signal\ndata: {\"topic\":\"orders\",\"epoch\":\"ep1\",\"seq\":1,\"op\":\"signal\",\"ver\":0," +
            "\"ts\":\"2026-01-02T03:04:05+00:00\"}\n\n",
            frame);
    }

    [Fact]
    public void SerializeSseFrame_PrettyPrintedPayloadIsCompactedToOneDataLine()
    {
        StreamEnvelope envelope = Envelopes.Create(StreamOp.Upsert, payload: "{\n  \"a\": 1,\r\n  \"b\": [1, 2]\n}");

        string frame = Encoding.UTF8.GetString(_serializer.SerializeSseFrame(envelope));
        string[] lines = frame.Split('\n');

        Assert.Equal(5, lines.Length); // id, event, data, "", ""
        Assert.StartsWith("data: ", lines[2], StringComparison.Ordinal);
        Assert.EndsWith(",\"payload\":{\"a\":1,\"b\":[1,2]}}", lines[2], StringComparison.Ordinal);
    }

    [Fact]
    public void SerializeSseFrame_InvalidJsonPayloadFallsBackToJsonString()
    {
        StreamEnvelope envelope = Envelopes.Create(StreamOp.Upsert, payload: "not json");

        string frame = Encoding.UTF8.GetString(_serializer.SerializeSseFrame(envelope));

        Assert.Contains("\"payload\":\"not json\"}", frame, StringComparison.Ordinal);
    }

    [Fact]
    public void SerializeSseFrame_RejectsEpochWithLineBreak()
    {
        var envelope = new StreamEnvelope("t", "bad\nepoch", 1, StreamOp.Signal, null, 0, null, Envelopes.FixedTs, null);

        Assert.Throws<ArgumentException>(() => _serializer.SerializeSseFrame(envelope));
    }

    [Fact]
    public void HeartbeatFrame_IsPingComment()
    {
        Assert.Equal(":ping\n\n", Encoding.UTF8.GetString(SseFrameSerializer.HeartbeatBytes));
        Assert.Equal(StreamFrameConstants.HeartbeatLine, Encoding.UTF8.GetString(SseFrameSerializer.HeartbeatBytes));

        var comments = new List<string>();
        var events = new List<SseEvent>();
        var parser = new SseLineParser(events.Add, comments.Add);
        parser.Feed(SseFrameSerializer.HeartbeatBytes, 0, SseFrameSerializer.HeartbeatBytes.Length);

        Assert.Equal(new[] { "ping" }, comments);
        Assert.Empty(events);
    }

    [Fact]
    public void ConnectedFrame_ExactFormat_ParsedByClient()
    {
        byte[] bytes = SseFrameSerializer.FormatConnectedFrame("conn-1", 15000);

        Assert.Equal("event: connected\ndata: {\"connId\":\"conn-1\",\"heartbeatMs\":15000}\n\n", Encoding.UTF8.GetString(bytes));

        SseEvent evt = ParseSingleEvent(bytes);
        Assert.Equal(StreamFrameConstants.ConnectedEvent, evt.EventType);
        ConnectedHandshake handshake = MinimalEnvelopeJson.ParseConnectedHandshake(evt.Data);
        Assert.Equal("conn-1", handshake.ConnId);
        Assert.Equal(15000, handshake.HeartbeatMs);
    }

    public static IEnumerable<object?[]> PayloadCases() => new[]
    {
        new object?[] { "{\"a\":1}" },
        new object?[] { "{\"order\":{\"lines\":[{\"sku\":\"X\",\"qty\":2},{\"sku\":\"Y\",\"qty\":-1.5e3}],\"meta\":{\"ok\":true,\"none\":null}}}" },
        new object?[] { "[1,2,3]" },
        new object?[] { "\"plain string\"" },
        new object?[] { "42" },
        new object?[] { "{\"text\":\"Tiếng Việt – 日本語 – Ελληνικά\"}" },
        new object?[] { "{\"emoji\":\"😀🚀\",\"escaped\":\"\\ud83d\\ude00\"}" },
        new object?[] { "{\"q\":\"he said \\\"hi\\\" \\\\ \\n\\t\"}" },
    };

    [Theory]
    [MemberData(nameof(PayloadCases))]
    public void ServerFrame_RoundTripsThroughServerAndClientDeserializers(string payload)
    {
        StreamEnvelope original = Envelopes.Create(StreamOp.Patch, key: "Khóa-1", version: 99, origin: "origin/Ω", payload: payload, seq: 12345);

        byte[] frame = _serializer.SerializeSseFrame(original);
        SseEvent evt = ParseSingleEvent(frame);

        Assert.Equal("ep1:12345", evt.Id);
        Assert.Equal("patch", evt.EventType);

        StreamEnvelope viaServer = _serializer.DeserializeEnvelope(evt.Data);
        StreamEnvelope viaClient = MinimalEnvelopeJson.ParseEnvelope(evt.Data);

        AssertSameEnvelope(original, viaServer);
        AssertSameEnvelope(original, viaClient);
        AssertJsonEquivalent(payload, viaServer.PayloadJson!);
        AssertJsonEquivalent(payload, viaClient.PayloadJson!);
    }

    [Fact]
    public void ServerFrame_NullPayload_ClientAndServerAgree()
    {
        StreamEnvelope original = Envelopes.Create(StreamOp.Delete, key: "k9", version: 4, payload: null);

        SseEvent evt = ParseSingleEvent(_serializer.SerializeSseFrame(original));

        Assert.Null(_serializer.DeserializeEnvelope(evt.Data).PayloadJson);
        Assert.Null(MinimalEnvelopeJson.ParseEnvelope(evt.Data).PayloadJson);
        Assert.DoesNotContain("payload", evt.Data, StringComparison.Ordinal);
    }

    [Fact]
    public void ClientSerializedEnvelope_IsReadableByServerDeserializer()
    {
        StreamEnvelope original = Envelopes.Create(StreamOp.Upsert, key: "k", version: 5, origin: "m-1", payload: "{\"x\":[1,{\"y\":\"😀\"}]}", seq: 8);

        string json = MinimalEnvelopeJson.SerializeEnvelope(original);
        StreamEnvelope parsed = _serializer.DeserializeEnvelope(json);

        AssertSameEnvelope(original, parsed);
        AssertJsonEquivalent(original.PayloadJson!, parsed.PayloadJson!);
    }

    [Fact]
    public void DeserializeEnvelope_RejectsMalformedInput()
    {
        Assert.ThrowsAny<JsonException>(() => _serializer.DeserializeEnvelope("[]"));
        Assert.ThrowsAny<JsonException>(() => _serializer.DeserializeEnvelope("{\"epoch\":\"e\",\"seq\":1,\"op\":\"upsert\"}"));
        Assert.ThrowsAny<JsonException>(() => _serializer.DeserializeEnvelope("{\"topic\":\"t\",\"epoch\":\"e\",\"seq\":1,\"op\":\"nope\"}"));
        Assert.Throws<FormatException>(() => MinimalEnvelopeJson.ParseEnvelope("{\"epoch\":\"e\"}"));
        Assert.False(MinimalEnvelopeJson.TryParseEnvelope("{broken", out _));
    }

    [Fact]
    public void SerializeSseFrame_IsDeterministicAcrossCalls()
    {
        StreamEnvelope envelope = Envelopes.Create(StreamOp.Upsert, payload: "{\"a\":1}");

        byte[] first = _serializer.SerializeSseFrame(envelope);
        byte[] second = _serializer.SerializeSseFrame(envelope);

        Assert.Equal(first, second);
        Assert.NotSame(first, second);
    }

    internal static SseEvent ParseSingleEvent(byte[] frame)
    {
        var events = new List<SseEvent>();
        var parser = new SseLineParser(events.Add);
        parser.Feed(frame, 0, frame.Length);
        return Assert.Single(events);
    }

    private static void AssertSameEnvelope(StreamEnvelope expected, StreamEnvelope actual)
    {
        Assert.Equal(expected.Topic, actual.Topic);
        Assert.Equal(expected.Epoch, actual.Epoch);
        Assert.Equal(expected.Seq, actual.Seq);
        Assert.Equal(expected.Op, actual.Op);
        Assert.Equal(expected.Key, actual.Key);
        Assert.Equal(expected.Version, actual.Version);
        Assert.Equal(expected.Origin, actual.Origin);
        Assert.Equal(expected.TimestampUtc, actual.TimestampUtc);
    }

    private static void AssertJsonEquivalent(string expected, string actual)
    {
        using JsonDocument a = JsonDocument.Parse(expected);
        using JsonDocument b = JsonDocument.Parse(actual);
        Assert.True(JsonElement.DeepEquals(a.RootElement, b.RootElement), $"Expected {expected} but got {actual}");
    }
}
