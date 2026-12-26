using System;
using System.Buffers;
using System.Buffers.Text;
using System.Globalization;
using System.Text;
using System.Text.Encodings.Web;
using System.Text.Json;
using StreamFlow.Abstractions;

namespace StreamFlow.Server;

/// <summary>
/// UTF-8 JSON Server-Sent Events serializer producing exact, immutable frame bytes.
/// </summary>
/// <remarks>
/// Frame layout: <c>id: {epoch}:{seq}\nevent: {op}\ndata: {json}\n\n</c>.
/// Payload JSON containing line breaks is re-emitted in compact form so that it can never split an SSE <c>data:</c> line.
/// </remarks>
public sealed class SseFrameSerializer : IStreamSerializer
{
    /// <summary>Heartbeat comment frame (<c>:ping\n\n</c>).</summary>
    public static readonly byte[] HeartbeatBytes = Encoding.UTF8.GetBytes(StreamFrameConstants.HeartbeatLine);

    private const int InitialBufferBytes = 1024;
    private const int MaxPooledBufferBytes = 256 * 1024;

    private static readonly JsonWriterOptions s_writerOptions = new()
    {
        // SSE is not embedded in HTML; relaxed escaping keeps non-ASCII text compact. Control characters are still escaped.
        Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping,
        Indented = false
    };

    private static readonly byte[] s_idPrefix = Encoding.UTF8.GetBytes("id: ");
    private static readonly byte[] s_eventPrefix = Encoding.UTF8.GetBytes("\nevent: ");
    private static readonly byte[] s_dataPrefix = Encoding.UTF8.GetBytes("\ndata: ");
    private static readonly byte[] s_connectedPrefix = Encoding.UTF8.GetBytes("event: " + StreamFrameConstants.ConnectedEvent + "\ndata: ");
    private static readonly byte[] s_frameTerminator = Encoding.UTF8.GetBytes("\n\n");

    private static readonly JsonEncodedText s_topic = JsonEncodedText.Encode("topic");
    private static readonly JsonEncodedText s_epoch = JsonEncodedText.Encode("epoch");
    private static readonly JsonEncodedText s_seq = JsonEncodedText.Encode("seq");
    private static readonly JsonEncodedText s_op = JsonEncodedText.Encode("op");
    private static readonly JsonEncodedText s_key = JsonEncodedText.Encode("key");
    private static readonly JsonEncodedText s_ver = JsonEncodedText.Encode("ver");
    private static readonly JsonEncodedText s_origin = JsonEncodedText.Encode("origin");
    private static readonly JsonEncodedText s_ts = JsonEncodedText.Encode("ts");
    private static readonly JsonEncodedText s_payload = JsonEncodedText.Encode("payload");
    private static readonly JsonEncodedText s_connId = JsonEncodedText.Encode("connId");
    private static readonly JsonEncodedText s_heartbeatMs = JsonEncodedText.Encode("heartbeatMs");

    [ThreadStatic]
    private static ArrayBufferWriter<byte>? t_buffer;

    [ThreadStatic]
    private static Utf8JsonWriter? t_writer;

    /// <inheritdoc />
    public string ContentType => StreamFrameConstants.EventStreamContentType;

    /// <inheritdoc />
    public byte[] SerializeSseFrame(StreamEnvelope envelope)
    {
        ArgumentNullException.ThrowIfNull(envelope);
        EnsureSingleLine(envelope.Epoch, nameof(envelope));

        string opName = StreamFrameConstants.ToEventName(envelope.Op);
        ArrayBufferWriter<byte> buffer = RentBuffer();
        Utf8JsonWriter writer = RentWriter(buffer);
        try
        {
            buffer.Write(s_idPrefix);
            WriteUtf8(buffer, envelope.Epoch);
            WriteByte(buffer, (byte)':');
            WriteInt64(buffer, envelope.Seq);
            buffer.Write(s_eventPrefix);
            WriteUtf8(buffer, opName);
            buffer.Write(s_dataPrefix);

            writer.WriteStartObject();
            writer.WriteString(s_topic, envelope.Topic);
            writer.WriteString(s_epoch, envelope.Epoch);
            writer.WriteNumber(s_seq, envelope.Seq);
            writer.WriteString(s_op, opName);
            if (envelope.Key is not null)
            {
                writer.WriteString(s_key, envelope.Key);
            }

            writer.WriteNumber(s_ver, envelope.Version);
            if (envelope.Origin is not null)
            {
                writer.WriteString(s_origin, envelope.Origin);
            }

            writer.WriteString(s_ts, envelope.TimestampUtc);
            WritePayload(writer, envelope.PayloadJson);
            writer.WriteEndObject();
            writer.Flush();

            buffer.Write(s_frameTerminator);
            return buffer.WrittenSpan.ToArray();
        }
        finally
        {
            Return(buffer, writer);
        }
    }

    /// <summary>
    /// Formats the <c>connected</c> handshake frame sent immediately after a stream opens.
    /// </summary>
    public static byte[] FormatConnectedFrame(string connId, int heartbeatMs)
    {
        ArgumentNullException.ThrowIfNull(connId);

        ArrayBufferWriter<byte> buffer = RentBuffer();
        Utf8JsonWriter writer = RentWriter(buffer);
        try
        {
            buffer.Write(s_connectedPrefix);
            writer.WriteStartObject();
            writer.WriteString(s_connId, connId);
            writer.WriteNumber(s_heartbeatMs, heartbeatMs);
            writer.WriteEndObject();
            writer.Flush();
            buffer.Write(s_frameTerminator);
            return buffer.WrittenSpan.ToArray();
        }
        finally
        {
            Return(buffer, writer);
        }
    }

    /// <inheritdoc />
    public StreamEnvelope DeserializeEnvelope(string json)
    {
        ArgumentNullException.ThrowIfNull(json);

        using JsonDocument document = JsonDocument.Parse(json);
        JsonElement root = document.RootElement;
        if (root.ValueKind != JsonValueKind.Object)
        {
            throw new JsonException("Envelope JSON must be an object.");
        }

        string topic = GetRequiredString(root, "topic");
        string epoch = GetRequiredString(root, "epoch");
        long seq = GetRequiredInt64(root, "seq");
        string opText = GetRequiredString(root, "op");
        if (!StreamFrameConstants.TryParseOp(opText, out StreamOp op))
        {
            throw new JsonException($"Unknown op '{opText}'.");
        }

        string? key = GetOptionalString(root, "key");
        long version = root.TryGetProperty("ver", out JsonElement verElement) && verElement.ValueKind == JsonValueKind.Number
            ? verElement.GetInt64()
            : 0;
        string? origin = GetOptionalString(root, "origin");

        DateTimeOffset timestamp = DateTimeOffset.UnixEpoch;
        if (root.TryGetProperty("ts", out JsonElement tsElement)
            && tsElement.ValueKind == JsonValueKind.String
            && tsElement.TryGetDateTimeOffset(out DateTimeOffset parsedTs))
        {
            timestamp = parsedTs;
        }

        string? payload = null;
        if (root.TryGetProperty("payload", out JsonElement payloadElement)
            && payloadElement.ValueKind != JsonValueKind.Null
            && payloadElement.ValueKind != JsonValueKind.Undefined)
        {
            payload = payloadElement.GetRawText();
        }

        return new StreamEnvelope(topic, epoch, seq, op, key, version, origin, timestamp, payload);
    }

    private static void WritePayload(Utf8JsonWriter writer, string? payloadJson)
    {
        if (string.IsNullOrWhiteSpace(payloadJson))
        {
            return;
        }

        writer.WritePropertyName(s_payload);

        if (payloadJson.AsSpan().IndexOfAny('\r', '\n') < 0)
        {
            try
            {
                // Validation runs before any byte is written, so the writer state is intact on failure.
                writer.WriteRawValue(payloadJson, skipInputValidation: false);
            }
            catch (JsonException)
            {
                writer.WriteStringValue(payloadJson);
            }

            return;
        }

        // Multi-line (pretty-printed) JSON would break SSE framing: re-emit it compactly.
        JsonDocument? document = null;
        try
        {
            document = JsonDocument.Parse(payloadJson);
        }
        catch (JsonException)
        {
            // Invalid JSON: fall back to a JSON string; the writer escapes CR/LF.
        }

        if (document is null)
        {
            writer.WriteStringValue(payloadJson);
            return;
        }

        using (document)
        {
            document.RootElement.WriteTo(writer);
        }
    }

    private static void EnsureSingleLine(string value, string paramName)
    {
        if (value.AsSpan().IndexOfAny('\r', '\n') >= 0)
        {
            throw new ArgumentException("SSE field values must not contain line breaks.", paramName);
        }
    }

    private static string GetRequiredString(JsonElement root, string name)
    {
        if (!root.TryGetProperty(name, out JsonElement element) || element.ValueKind != JsonValueKind.String)
        {
            throw new JsonException($"Envelope property '{name}' is missing or not a string.");
        }

        return element.GetString()!;
    }

    private static long GetRequiredInt64(JsonElement root, string name)
    {
        if (!root.TryGetProperty(name, out JsonElement element))
        {
            throw new JsonException($"Envelope property '{name}' is missing.");
        }

        if (element.ValueKind == JsonValueKind.Number && element.TryGetInt64(out long value))
        {
            return value;
        }

        if (element.ValueKind == JsonValueKind.String
            && long.TryParse(element.GetString(), NumberStyles.None, CultureInfo.InvariantCulture, out value))
        {
            return value;
        }

        throw new JsonException($"Envelope property '{name}' is not a valid integer.");
    }

    private static string? GetOptionalString(JsonElement root, string name) =>
        root.TryGetProperty(name, out JsonElement element) && element.ValueKind == JsonValueKind.String
            ? element.GetString()
            : null;

    private static void WriteUtf8(ArrayBufferWriter<byte> buffer, string value)
    {
        Span<byte> span = buffer.GetSpan(Encoding.UTF8.GetMaxByteCount(value.Length));
        int written = Encoding.UTF8.GetBytes(value, span);
        buffer.Advance(written);
    }

    private static void WriteByte(ArrayBufferWriter<byte> buffer, byte value)
    {
        buffer.GetSpan(1)[0] = value;
        buffer.Advance(1);
    }

    private static void WriteInt64(ArrayBufferWriter<byte> buffer, long value)
    {
        Span<byte> span = buffer.GetSpan(20);
        if (!Utf8Formatter.TryFormat(value, span, out int written))
        {
            throw new InvalidOperationException("Failed to format sequence number.");
        }

        buffer.Advance(written);
    }

    private static ArrayBufferWriter<byte> RentBuffer()
    {
        ArrayBufferWriter<byte>? buffer = t_buffer;
        t_buffer = null;
        return buffer ?? new ArrayBufferWriter<byte>(InitialBufferBytes);
    }

    private static Utf8JsonWriter RentWriter(ArrayBufferWriter<byte> buffer)
    {
        Utf8JsonWriter? writer = t_writer;
        t_writer = null;
        if (writer is null)
        {
            return new Utf8JsonWriter(buffer, s_writerOptions);
        }

        writer.Reset(buffer);
        return writer;
    }

    private static void Return(ArrayBufferWriter<byte> buffer, Utf8JsonWriter writer)
    {
        writer.Reset();
        if (buffer.Capacity <= MaxPooledBufferBytes)
        {
            buffer.ResetWrittenCount();
            t_buffer = buffer;
            t_writer = writer;
        }
        else
        {
            writer.Dispose();
        }
    }
}
