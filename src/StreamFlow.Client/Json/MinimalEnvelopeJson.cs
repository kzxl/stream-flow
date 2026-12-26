using System;
using System.Collections.Generic;
using System.Globalization;
using System.Text;
using StreamFlow.Abstractions;

namespace StreamFlow.Client;

/// <summary>
/// Zero-dependency RFC 8259 JSON reader/writer for the StreamFlow wire contracts.
/// Behaves identically on <c>net462</c>, <c>netstandard2.0</c> and <c>net8.0</c>.
/// </summary>
/// <remarks>
/// Property names are matched case-sensitively (camelCase). Unknown properties are validated and skipped.
/// When a property appears more than once, the last occurrence wins.
/// </remarks>
public static class MinimalEnvelopeJson
{
    private const string IsoUtcFormat = "yyyy-MM-dd'T'HH:mm:ss.fffffff'Z'";

    /// <summary>
    /// Parses a <see cref="StreamEnvelope"/>. <c>payload</c> is captured as the verbatim raw JSON slice
    /// (any JSON value, including <c>null</c> which is returned as the text <c>"null"</c>); a missing
    /// <c>payload</c> yields <see langword="null"/>.
    /// </summary>
    /// <exception cref="FormatException">The input is not valid JSON or required fields are missing.</exception>
    public static StreamEnvelope ParseEnvelope(string json)
    {
        if (json == null)
        {
            throw new ArgumentNullException(nameof(json));
        }

        var reader = new JsonTokenReader(json);
        string? topic = null;
        string? epoch = null;
        long seq = 0;
        StreamOp op = StreamOp.Signal;
        string? key = null;
        long version = 0;
        string? origin = null;
        DateTimeOffset timestamp = default;
        string? payload = null;

        if (reader.PeekKind() != JsonValueKind.Object)
        {
            throw reader.Error("Envelope must be a JSON object.");
        }

        if (reader.BeginObject())
        {
            do
            {
                string name = reader.ReadPropertyName();
                switch (name)
                {
                    case "topic":
                        topic = ReadScalarAsString(reader);
                        break;
                    case "epoch":
                        epoch = ReadScalarAsString(reader);
                        break;
                    case "seq":
                        seq = ReadInt64OrNull(reader, 0);
                        break;
                    case "op":
                        op = ReadOp(reader);
                        break;
                    case "key":
                        key = ReadScalarAsString(reader);
                        break;
                    case "ver":
                        version = ReadInt64OrNull(reader, 0);
                        break;
                    case "origin":
                        origin = ReadScalarAsString(reader);
                        break;
                    case "ts":
                        timestamp = ReadTimestamp(reader);
                        break;
                    case "payload":
                        payload = reader.ReadRawValue();
                        break;
                    default:
                        reader.SkipValue();
                        break;
                }
            }
            while (reader.NextObjectMember());
        }

        reader.ExpectEnd();

        if (topic == null)
        {
            throw new FormatException("Envelope is missing required 'topic'.");
        }

        if (epoch == null)
        {
            throw new FormatException("Envelope is missing required 'epoch'.");
        }

        return new StreamEnvelope(topic, epoch, seq, op, key, version, origin, timestamp, payload);
    }

    /// <summary>Non-throwing variant of <see cref="ParseEnvelope(string)"/>.</summary>
    public static bool TryParseEnvelope(string? json, out StreamEnvelope? envelope)
    {
        envelope = null;
        if (json == null)
        {
            return false;
        }

        try
        {
            envelope = ParseEnvelope(json);
            return true;
        }
        catch (FormatException)
        {
            return false;
        }
    }

    /// <summary>Parses the SSE <c>connected</c> payload <c>{ connId, heartbeatMs }</c>.</summary>
    public static ConnectedHandshake ParseConnectedHandshake(string json)
    {
        if (json == null)
        {
            throw new ArgumentNullException(nameof(json));
        }

        var reader = new JsonTokenReader(json);
        string? connId = null;
        long heartbeatMs = 0;
        if (reader.PeekKind() != JsonValueKind.Object)
        {
            throw reader.Error("Handshake must be a JSON object.");
        }

        if (reader.BeginObject())
        {
            do
            {
                switch (reader.ReadPropertyName())
                {
                    case "connId":
                        connId = ReadScalarAsString(reader);
                        break;
                    case "heartbeatMs":
                        heartbeatMs = ReadInt64OrNull(reader, 0);
                        break;
                    default:
                        reader.SkipValue();
                        break;
                }
            }
            while (reader.NextObjectMember());
        }

        reader.ExpectEnd();
        if (string.IsNullOrEmpty(connId))
        {
            throw new FormatException("Handshake is missing required 'connId'.");
        }

        int hb = heartbeatMs <= 0 ? 0 : heartbeatMs > int.MaxValue ? int.MaxValue : (int)heartbeatMs;
        return new ConnectedHandshake(connId!, hb);
    }

    /// <summary>Parses <c>{ ticket, expiresAtUtc }</c>. <c>expiresAtUtc</c> may be ISO-8601 text or Unix milliseconds.</summary>
    public static TicketResponse ParseTicketResponse(string json)
    {
        if (json == null)
        {
            throw new ArgumentNullException(nameof(json));
        }

        var reader = new JsonTokenReader(json);
        string? ticket = null;
        DateTimeOffset expires = default;
        if (reader.PeekKind() != JsonValueKind.Object)
        {
            throw reader.Error("Ticket response must be a JSON object.");
        }

        if (reader.BeginObject())
        {
            do
            {
                switch (reader.ReadPropertyName())
                {
                    case "ticket":
                        ticket = ReadScalarAsString(reader);
                        break;
                    case "expiresAtUtc":
                        expires = ReadTimestamp(reader);
                        break;
                    default:
                        reader.SkipValue();
                        break;
                }
            }
            while (reader.NextObjectMember());
        }

        reader.ExpectEnd();
        if (string.IsNullOrEmpty(ticket))
        {
            throw new FormatException("Ticket response is missing required 'ticket'.");
        }

        return new TicketResponse(ticket!, expires);
    }

    /// <summary>
    /// Parses <c>{ results: [{ topic, epoch, seq, allowed, denyReason, replayed, resyncRequired }] }</c>.
    /// A bare top-level array of results is also accepted.
    /// </summary>
    public static SubscribeResponse ParseSubscribeResponse(string json)
    {
        if (json == null)
        {
            throw new ArgumentNullException(nameof(json));
        }

        var reader = new JsonTokenReader(json);
        IReadOnlyList<TopicSubscribeResult> results = Array.Empty<TopicSubscribeResult>();
        JsonValueKind kind = reader.PeekKind();
        if (kind == JsonValueKind.Array)
        {
            results = ReadResultArray(reader);
        }
        else if (kind == JsonValueKind.Object)
        {
            if (reader.BeginObject())
            {
                do
                {
                    if (reader.ReadPropertyName() == "results")
                    {
                        if (reader.PeekKind() == JsonValueKind.Null)
                        {
                            reader.ReadNull();
                            results = Array.Empty<TopicSubscribeResult>();
                        }
                        else
                        {
                            results = ReadResultArray(reader);
                        }
                    }
                    else
                    {
                        reader.SkipValue();
                    }
                }
                while (reader.NextObjectMember());
            }
        }
        else
        {
            throw reader.Error("Subscribe response must be a JSON object or array.");
        }

        reader.ExpectEnd();
        return new SubscribeResponse(results);
    }

    /// <summary>
    /// Serializes <c>{ "add": [{ topic, sinceEpoch, sinceSeq }], "remove": ["topic", ...] }</c>.
    /// <c>sinceEpoch</c>/<c>sinceSeq</c> are omitted when unknown.
    /// </summary>
    public static string SerializeSubscribeRequest(IEnumerable<TopicSubscribeItem>? add, IEnumerable<string>? remove)
    {
        var sb = new StringBuilder(128);
        sb.Append("{\"add\":[");
        bool first = true;
        if (add != null)
        {
            foreach (TopicSubscribeItem item in add)
            {
                if (item == null)
                {
                    continue;
                }

                if (!first)
                {
                    sb.Append(',');
                }

                first = false;
                sb.Append("{\"topic\":");
                WriteString(sb, item.Topic);
                if (item.SinceEpoch != null)
                {
                    sb.Append(",\"sinceEpoch\":");
                    WriteString(sb, item.SinceEpoch);
                }

                if (item.SinceSeq.HasValue)
                {
                    sb.Append(",\"sinceSeq\":");
                    sb.Append(item.SinceSeq.Value.ToString(CultureInfo.InvariantCulture));
                }

                sb.Append('}');
            }
        }

        sb.Append("],\"remove\":[");
        first = true;
        if (remove != null)
        {
            foreach (string topic in remove)
            {
                if (topic == null)
                {
                    continue;
                }

                if (!first)
                {
                    sb.Append(',');
                }

                first = false;
                WriteString(sb, topic);
            }
        }

        sb.Append("]}");
        return sb.ToString();
    }

    /// <summary>
    /// Serializes a <see cref="StreamEnvelope"/> using camelCase wire names. <c>payload</c> is written verbatim
    /// (validated as JSON) and omitted when <see cref="StreamEnvelope.PayloadJson"/> is <see langword="null"/>.
    /// </summary>
    public static string SerializeEnvelope(StreamEnvelope envelope)
    {
        if (envelope == null)
        {
            throw new ArgumentNullException(nameof(envelope));
        }

        var sb = new StringBuilder(128 + (envelope.PayloadJson?.Length ?? 0));
        sb.Append("{\"topic\":");
        WriteString(sb, envelope.Topic);
        sb.Append(",\"epoch\":");
        WriteString(sb, envelope.Epoch);
        sb.Append(",\"seq\":").Append(envelope.Seq.ToString(CultureInfo.InvariantCulture));
        sb.Append(",\"op\":");
        WriteString(sb, envelope.Op == StreamOp.Heartbeat ? "heartbeat" : StreamFrameConstants.ToEventName(envelope.Op));
        sb.Append(",\"key\":");
        WriteNullableString(sb, envelope.Key);
        sb.Append(",\"ver\":").Append(envelope.Version.ToString(CultureInfo.InvariantCulture));
        sb.Append(",\"origin\":");
        WriteNullableString(sb, envelope.Origin);
        sb.Append(",\"ts\":");
        WriteString(sb, envelope.TimestampUtc.UtcDateTime.ToString(IsoUtcFormat, CultureInfo.InvariantCulture));
        if (envelope.PayloadJson != null)
        {
            var validator = new JsonTokenReader(envelope.PayloadJson);
            validator.SkipValue();
            validator.ExpectEnd();
            sb.Append(",\"payload\":").Append(envelope.PayloadJson.Trim());
        }

        sb.Append('}');
        return sb.ToString();
    }

    /// <summary>Returns <paramref name="value"/> as a quoted, escaped JSON string literal.</summary>
    public static string EscapeString(string value)
    {
        if (value == null)
        {
            throw new ArgumentNullException(nameof(value));
        }

        var sb = new StringBuilder(value.Length + 2);
        WriteString(sb, value);
        return sb.ToString();
    }

    /// <summary>Parses a single JSON string literal (including quotes), resolving all escapes.</summary>
    public static string UnescapeString(string jsonStringLiteral)
    {
        if (jsonStringLiteral == null)
        {
            throw new ArgumentNullException(nameof(jsonStringLiteral));
        }

        var reader = new JsonTokenReader(jsonStringLiteral);
        if (reader.PeekKind() != JsonValueKind.String)
        {
            throw reader.Error("Expected JSON string literal.");
        }

        string result = reader.ReadString();
        reader.ExpectEnd();
        return result;
    }

    /// <summary>Validates that <paramref name="json"/> is exactly one RFC 8259 JSON value.</summary>
    public static bool IsValidJson(string? json)
    {
        if (json == null)
        {
            return false;
        }

        try
        {
            var reader = new JsonTokenReader(json);
            reader.SkipValue();
            reader.ExpectEnd();
            return true;
        }
        catch (FormatException)
        {
            return false;
        }
    }

    /// <summary>Appends <paramref name="value"/> as a quoted JSON string literal.</summary>
    public static void WriteString(StringBuilder sb, string value)
    {
        if (sb == null)
        {
            throw new ArgumentNullException(nameof(sb));
        }

        if (value == null)
        {
            throw new ArgumentNullException(nameof(value));
        }

        sb.Append('"');
        int runStart = 0;
        for (int i = 0; i < value.Length; i++)
        {
            char c = value[i];
            string? escape = null;
            bool hex = false;
            switch (c)
            {
                case '"': escape = "\\\""; break;
                case '\\': escape = "\\\\"; break;
                case '\b': escape = "\\b"; break;
                case '\f': escape = "\\f"; break;
                case '\n': escape = "\\n"; break;
                case '\r': escape = "\\r"; break;
                case '\t': escape = "\\t"; break;
                default:
                    if (c < 0x20 || c == '\u2028' || c == '\u2029')
                    {
                        hex = true;
                    }
                    else if (char.IsHighSurrogate(c))
                    {
                        // Valid pair: copy verbatim. Lone surrogate: escape so the output stays encodable as UTF-8.
                        if (i + 1 < value.Length && char.IsLowSurrogate(value[i + 1]))
                        {
                            i++;
                            continue;
                        }

                        hex = true;
                    }
                    else if (char.IsLowSurrogate(c))
                    {
                        hex = true;
                    }

                    break;
            }

            if (escape == null && !hex)
            {
                continue;
            }

            sb.Append(value, runStart, i - runStart);
            if (escape != null)
            {
                sb.Append(escape);
            }
            else
            {
                sb.Append("\\u").Append(((int)c).ToString("x4", CultureInfo.InvariantCulture));
            }

            runStart = i + 1;
        }

        sb.Append(value, runStart, value.Length - runStart);
        sb.Append('"');
    }

    private static void WriteNullableString(StringBuilder sb, string? value)
    {
        if (value == null)
        {
            sb.Append("null");
        }
        else
        {
            WriteString(sb, value);
        }
    }

    private static List<TopicSubscribeResult> ReadResultArray(JsonTokenReader reader)
    {
        var list = new List<TopicSubscribeResult>();
        if (reader.PeekKind() != JsonValueKind.Array)
        {
            throw reader.Error("'results' must be an array.");
        }

        if (!reader.BeginArray())
        {
            return list;
        }

        do
        {
            list.Add(ReadResult(reader));
        }
        while (reader.NextArrayElement());

        return list;
    }

    private static TopicSubscribeResult ReadResult(JsonTokenReader reader)
    {
        if (reader.PeekKind() != JsonValueKind.Object)
        {
            throw reader.Error("Subscribe result must be a JSON object.");
        }

        string? topic = null;
        string? epoch = null;
        long seq = 0;
        bool allowed = false;
        string? denyReason = null;
        bool replayed = false;
        bool resyncRequired = false;

        if (reader.BeginObject())
        {
            do
            {
                switch (reader.ReadPropertyName())
                {
                    case "topic":
                        topic = ReadScalarAsString(reader);
                        break;
                    case "epoch":
                        epoch = ReadScalarAsString(reader);
                        break;
                    case "seq":
                        seq = ReadInt64OrNull(reader, 0);
                        break;
                    case "allowed":
                        allowed = ReadBooleanOrNull(reader);
                        break;
                    case "denyReason":
                        denyReason = ReadScalarAsString(reader);
                        break;
                    case "replayed":
                        replayed = ReadBooleanOrNull(reader);
                        break;
                    case "resyncRequired":
                        resyncRequired = ReadBooleanOrNull(reader);
                        break;
                    default:
                        reader.SkipValue();
                        break;
                }
            }
            while (reader.NextObjectMember());
        }

        if (string.IsNullOrEmpty(topic))
        {
            throw new FormatException("Subscribe result is missing required 'topic'.");
        }

        return new TopicSubscribeResult(topic!, epoch ?? string.Empty, seq, allowed, denyReason, replayed, resyncRequired);
    }

    /// <summary>Reads a string; numbers and booleans are returned as raw text; <c>null</c> yields <see langword="null"/>.</summary>
    private static string? ReadScalarAsString(JsonTokenReader reader)
    {
        switch (reader.PeekKind())
        {
            case JsonValueKind.String:
                return reader.ReadString();
            case JsonValueKind.Null:
                reader.ReadNull();
                return null;
            case JsonValueKind.Number:
                return reader.ReadNumberToken();
            case JsonValueKind.True:
            case JsonValueKind.False:
                return reader.ReadBoolean() ? "true" : "false";
            default:
                throw reader.Error("Expected scalar value.");
        }
    }

    private static long ReadInt64OrNull(JsonTokenReader reader, long fallback)
    {
        switch (reader.PeekKind())
        {
            case JsonValueKind.Number:
                return reader.ReadInt64();
            case JsonValueKind.Null:
                reader.ReadNull();
                return fallback;
            case JsonValueKind.String:
                string text = reader.ReadString();
                if (long.TryParse(text, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out long value))
                {
                    return value;
                }

                throw reader.Error("String '" + text + "' is not a 64-bit integer.");
            default:
                throw reader.Error("Expected integer.");
        }
    }

    private static bool ReadBooleanOrNull(JsonTokenReader reader)
    {
        if (reader.PeekKind() == JsonValueKind.Null)
        {
            reader.ReadNull();
            return false;
        }

        return reader.ReadBoolean();
    }

    private static StreamOp ReadOp(JsonTokenReader reader)
    {
        switch (reader.PeekKind())
        {
            case JsonValueKind.String:
                string text = reader.ReadString();
                if (StreamFrameConstants.TryParseOp(text, out StreamOp op))
                {
                    return op;
                }

                throw reader.Error("Unknown op '" + text + "'.");
            case JsonValueKind.Number:
                long code = reader.ReadInt64();
                if (code >= (long)StreamOp.Signal && code <= (long)StreamOp.Heartbeat)
                {
                    return (StreamOp)code;
                }

                throw reader.Error("Unknown op code.");
            default:
                throw reader.Error("Expected op string or number.");
        }
    }

    private static DateTimeOffset ReadTimestamp(JsonTokenReader reader)
    {
        switch (reader.PeekKind())
        {
            case JsonValueKind.Null:
                reader.ReadNull();
                return default;
            case JsonValueKind.Number:
                long ms = reader.ReadInt64();
                try
                {
                    return DateTimeOffset.FromUnixTimeMilliseconds(ms);
                }
                catch (ArgumentOutOfRangeException)
                {
                    throw reader.Error("Unix timestamp out of range.");
                }

            case JsonValueKind.String:
                string text = reader.ReadString();
                if (DateTimeOffset.TryParse(
                        text,
                        CultureInfo.InvariantCulture,
                        DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal,
                        out DateTimeOffset parsed))
                {
                    return parsed;
                }

                throw reader.Error("Invalid timestamp '" + text + "'.");
            default:
                throw reader.Error("Expected timestamp string or number.");
        }
    }
}
