using System;
using StreamFlow.Abstractions;
using StreamFlow.Client;
using Xunit;

namespace StreamFlow.Net462Tests;

public sealed class MinimalEnvelopeJsonTests
{
    private static readonly DateTimeOffset Ts = new DateTimeOffset(2026, 1, 2, 3, 4, 5, TimeSpan.Zero);

    [Fact]
    public void Envelope_RoundTrip_PreservesAllFields()
    {
        var original = new StreamEnvelope("orders", "ep1", 42, StreamOp.Upsert, "k1", 7, "m-1", Ts, "{\"a\":1}");

        string json = MinimalEnvelopeJson.SerializeEnvelope(original);
        StreamEnvelope parsed = MinimalEnvelopeJson.ParseEnvelope(json);

        Assert.Equal("orders", parsed.Topic);
        Assert.Equal("ep1", parsed.Epoch);
        Assert.Equal(42, parsed.Seq);
        Assert.Equal(StreamOp.Upsert, parsed.Op);
        Assert.Equal("k1", parsed.Key);
        Assert.Equal(7, parsed.Version);
        Assert.Equal("m-1", parsed.Origin);
        Assert.Equal(Ts, parsed.TimestampUtc);
        Assert.Equal("{\"a\":1}", parsed.PayloadJson);
    }

    [Theory]
    [InlineData("{\"order\":{\"lines\":[{\"sku\":\"X\",\"qty\":2},{\"sku\":\"Y\",\"qty\":-1.5e3}],\"meta\":{\"ok\":true,\"none\":null}}}")]
    [InlineData("[1,[2,[3,[4]]],{\"deep\":{\"deeper\":{\"deepest\":[]}}}]")]
    [InlineData("{\"text\":\"Tiếng Việt – 日本語\"}")]
    [InlineData("{\"emoji\":\"\uD83D\uDE00\uD83D\uDE80\"}")]
    [InlineData("{\"escaped\":\"\\ud83d\\ude00 \\\"q\\\" \\\\ \\n\"}")]
    [InlineData("\"plain\"")]
    [InlineData("12.5")]
    public void NestedAndUnicodePayloads_AreCapturedVerbatim(string payload)
    {
        var original = new StreamEnvelope("t", "e", 1, StreamOp.Patch, "k", 1, null, Ts, payload);

        StreamEnvelope parsed = MinimalEnvelopeJson.ParseEnvelope(MinimalEnvelopeJson.SerializeEnvelope(original));

        Assert.Equal(payload, parsed.PayloadJson);
    }

    [Fact]
    public void ServerStyleEnvelope_IsParsed()
    {
        const string json = "{\"topic\":\"orders\",\"epoch\":\"ep1\",\"seq\":7,\"op\":\"delete\",\"key\":\"k1\",\"ver\":3," +
                            "\"ts\":\"2026-01-02T03:04:05+00:00\",\"payload\":{\"a\":[1,2]},\"unknown\":{\"x\":[true,false,null]}}";

        StreamEnvelope parsed = MinimalEnvelopeJson.ParseEnvelope(json);

        Assert.Equal(StreamOp.Delete, parsed.Op);
        Assert.Equal(Ts, parsed.TimestampUtc);
        Assert.Null(parsed.Origin);
        Assert.Equal("{\"a\":[1,2]}", parsed.PayloadJson);
    }

    [Fact]
    public void MissingAndNullPayload_AreDistinguished()
    {
        Assert.Null(MinimalEnvelopeJson.ParseEnvelope("{\"topic\":\"t\",\"epoch\":\"e\"}").PayloadJson);
        Assert.Equal("null", MinimalEnvelopeJson.ParseEnvelope("{\"topic\":\"t\",\"epoch\":\"e\",\"payload\":null}").PayloadJson);
    }

    [Fact]
    public void SurrogatePairs_RoundTripThroughEscapeAndUnescape()
    {
        const string text = "A\uD83D\uDE00B";

        string literal = MinimalEnvelopeJson.EscapeString(text);

        Assert.Equal("\"A\uD83D\uDE00B\"", literal); // valid pairs are copied verbatim
        Assert.Equal(text, MinimalEnvelopeJson.UnescapeString(literal));
        Assert.Equal(text, MinimalEnvelopeJson.UnescapeString("\"A\\ud83d\\ude00B\""));
    }

    [Fact]
    public void LoneSurrogatesAndControlChars_AreEscaped()
    {
        Assert.Equal("\"\\ud83d\"", MinimalEnvelopeJson.EscapeString("\uD83D"));
        Assert.Equal("\"\\ude00\"", MinimalEnvelopeJson.EscapeString("\uDE00"));
        Assert.Equal("\"\\u0001\\n\\t\\\"\\\\\"", MinimalEnvelopeJson.EscapeString("\u0001\n\t\"\\"));
        Assert.Equal("\"\\u2028\"", MinimalEnvelopeJson.EscapeString("\u2028"));
    }

    [Fact]
    public void InvalidJson_IsRejected()
    {
        Assert.Throws<FormatException>(() => MinimalEnvelopeJson.ParseEnvelope("{\"topic\":\"t\",\"epoch\":"));
        Assert.Throws<FormatException>(() => MinimalEnvelopeJson.ParseEnvelope("{\"epoch\":\"e\"}"));
        Assert.Throws<FormatException>(() => MinimalEnvelopeJson.ParseEnvelope("[]"));
        Assert.False(MinimalEnvelopeJson.TryParseEnvelope("{oops}", out StreamEnvelope? envelope));
        Assert.Null(envelope);
        Assert.False(MinimalEnvelopeJson.IsValidJson("{\"a\":1} trailing"));
        Assert.True(MinimalEnvelopeJson.IsValidJson(" {\"a\":[1,2,{}]} "));
    }

    [Fact]
    public void HandshakeAndSubscribeResponse_AreParsed()
    {
        ConnectedHandshake handshake = MinimalEnvelopeJson.ParseConnectedHandshake("{\"connId\":\"abc\",\"heartbeatMs\":15000}");
        Assert.Equal("abc", handshake.ConnId);
        Assert.Equal(15000, handshake.HeartbeatMs);

        SubscribeResponse response = MinimalEnvelopeJson.ParseSubscribeResponse(
            "{\"results\":[{\"topic\":\"orders\",\"epoch\":\"ep\",\"seq\":3,\"allowed\":true,\"denyReason\":null,\"replayed\":false,\"resyncRequired\":true}]}");
        TopicSubscribeResult result = Assert.Single(response.Results);
        Assert.Equal("orders", result.Topic);
        Assert.Equal(3, result.Seq);
        Assert.True(result.Allowed);
        Assert.True(result.ResyncRequired);
    }

    [Fact]
    public void SubscribeRequest_IsSerialized()
    {
        string body = MinimalEnvelopeJson.SerializeSubscribeRequest(
            new[] { new TopicSubscribeItem("a", "ep", 5), new TopicSubscribeItem("b\"c") },
            new[] { "x" });

        Assert.Equal("{\"add\":[{\"topic\":\"a\",\"sinceEpoch\":\"ep\",\"sinceSeq\":5},{\"topic\":\"b\\\"c\"}],\"remove\":[\"x\"]}", body);
    }
}
