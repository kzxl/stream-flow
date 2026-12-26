using System;
using System.Collections.Generic;
using System.Globalization;
using System.Net.Http;
using System.Net.Http.Headers;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

namespace StreamFlow.Demo.WinForms;

/// <summary>Response of <c>GET /api/demo/snapshot</c>.</summary>
public sealed class DemoSnapshot
{
    public DemoSnapshot(string topic, string epoch, long seq, IReadOnlyList<Dictionary<string, object?>> rows)
    {
        Topic = topic;
        Epoch = epoch;
        Seq = seq;
        Rows = rows;
    }

    public string Topic { get; }

    public string Epoch { get; }

    public long Seq { get; }

    /// <summary>Raw row objects; apply them with <see cref="OrderJson.Apply"/>.</summary>
    public IReadOnlyList<Dictionary<string, object?>> Rows { get; }
}

/// <summary>Response of <c>POST /api/demo/burst</c>.</summary>
public sealed class DemoBurstResponse
{
    public DemoBurstResponse(long published, long staleSent, double elapsedMs, string epoch, long seq)
    {
        Published = published;
        StaleSent = staleSent;
        ElapsedMs = elapsedMs;
        Epoch = epoch;
        Seq = seq;
    }

    public long Published { get; }

    public long StaleSent { get; }

    public double ElapsedMs { get; }

    public string Epoch { get; }

    public long Seq { get; }
}

/// <summary>Response of <c>POST /api/demo/gap</c> and <c>POST /api/demo/reset-epoch</c>.</summary>
public sealed class DemoCursorResponse
{
    public DemoCursorResponse(long published, string epoch, long seq)
    {
        Published = published;
        Epoch = epoch;
        Seq = seq;
    }

    public long Published { get; }

    public string Epoch { get; }

    public long Seq { get; }
}

/// <summary>
/// Zero-dependency client for the demo control endpoints of <c>StreamFlow.Demo.Server</c>.
/// Uses its own <see cref="HttpClient"/> so control calls keep working while the stream transport is paused.
/// </summary>
public sealed class DemoApiClient : IDisposable
{
    private readonly HttpClient _http;
    private readonly Uri _baseUri;

    public DemoApiClient(Uri baseUri)
    {
        _baseUri = baseUri ?? throw new ArgumentNullException(nameof(baseUri));
        _http = new HttpClient { Timeout = TimeSpan.FromSeconds(20) };
        _http.DefaultRequestHeaders.Accept.Add(new MediaTypeWithQualityHeaderValue("application/json"));
    }

    public async Task<DemoSnapshot> GetSnapshotAsync(CancellationToken ct = default)
    {
        Dictionary<string, object?> root = await SendAsync(HttpMethod.Get, "api/demo/snapshot", ct).ConfigureAwait(false);
        var rows = new List<Dictionary<string, object?>>();
        if (root.TryGetValue("rows", out object? rawRows) && rawRows is List<object?> list)
        {
            foreach (object? item in list)
            {
                if (item is Dictionary<string, object?> row)
                {
                    rows.Add(row);
                }
            }
        }

        return new DemoSnapshot(
            DemoJson.GetString(root, "topic") ?? "orders",
            DemoJson.GetString(root, "epoch") ?? string.Empty,
            DemoJson.GetInt64(root, "seq") ?? 0,
            rows);
    }

    public async Task<DemoBurstResponse> PostBurstAsync(int count, int keys, CancellationToken ct = default)
    {
        string path = "api/demo/burst?count=" + count.ToString(CultureInfo.InvariantCulture)
            + "&keys=" + keys.ToString(CultureInfo.InvariantCulture);
        Dictionary<string, object?> root = await SendAsync(HttpMethod.Post, path, ct).ConfigureAwait(false);
        return new DemoBurstResponse(
            DemoJson.GetInt64(root, "published") ?? 0,
            DemoJson.GetInt64(root, "staleSent") ?? 0,
            DemoJson.GetDouble(root, "elapsedMs") ?? 0,
            DemoJson.GetString(root, "epoch") ?? string.Empty,
            DemoJson.GetInt64(root, "seq") ?? 0);
    }

    public async Task<DemoCursorResponse> PostGapAsync(int count, CancellationToken ct = default)
    {
        string path = "api/demo/gap?count=" + count.ToString(CultureInfo.InvariantCulture);
        Dictionary<string, object?> root = await SendAsync(HttpMethod.Post, path, ct).ConfigureAwait(false);
        return new DemoCursorResponse(
            DemoJson.GetInt64(root, "published") ?? 0,
            DemoJson.GetString(root, "epoch") ?? string.Empty,
            DemoJson.GetInt64(root, "seq") ?? 0);
    }

    public async Task<DemoCursorResponse> ResetEpochAsync(CancellationToken ct = default)
    {
        Dictionary<string, object?> root = await SendAsync(HttpMethod.Post, "api/demo/reset-epoch", ct).ConfigureAwait(false);
        return new DemoCursorResponse(
            0,
            DemoJson.GetString(root, "epoch") ?? string.Empty,
            DemoJson.GetInt64(root, "seq") ?? 0);
    }

    public void Dispose() => _http.Dispose();

    private async Task<Dictionary<string, object?>> SendAsync(HttpMethod method, string relativePath, CancellationToken ct)
    {
        var uri = new Uri(_baseUri.GetLeftPart(UriPartial.Path).TrimEnd('/') + "/" + relativePath, UriKind.Absolute);
        using var request = new HttpRequestMessage(method, uri);
        if (method == HttpMethod.Post)
        {
            request.Content = new StringContent(string.Empty, Encoding.UTF8, "application/json");
        }

        using HttpResponseMessage response = await _http.SendAsync(request, ct).ConfigureAwait(false);
        string body = response.Content == null ? string.Empty : await response.Content.ReadAsStringAsync().ConfigureAwait(false);
        if (!response.IsSuccessStatusCode)
        {
            throw new HttpRequestException(
                method.Method + " /" + relativePath + " failed with HTTP "
                + ((int)response.StatusCode).ToString(CultureInfo.InvariantCulture) + " (" + response.ReasonPhrase + ").");
        }

        if (DemoJson.Parse(body) is Dictionary<string, object?> root)
        {
            return root;
        }

        throw new FormatException(method.Method + " /" + relativePath + " did not return a JSON object.");
    }
}

/// <summary>
/// Transport gate for the SSE client (<see cref="StreamFlow.Client.StreamClientOptions.HttpMessageHandler"/>).
/// While closed, new stream requests wait (honouring cancellation) instead of reaching the server, which simulates an
/// offline window without tearing down the client and its tracked <c>(epoch, seq)</c> cursors.
/// </summary>
public sealed class StreamGateHandler : DelegatingHandler
{
    private readonly object _sync = new object();
    private TaskCompletionSource<bool> _open;

    public StreamGateHandler()
        : base(new HttpClientHandler())
    {
        _open = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        _open.SetResult(true);
    }

    /// <summary><see langword="true"/> while requests are held back.</summary>
    public bool IsClosed
    {
        get
        {
            lock (_sync)
            {
                return !_open.Task.IsCompleted;
            }
        }
    }

    /// <summary>Holds every subsequent request until <see cref="Open"/> is called.</summary>
    public void Close()
    {
        lock (_sync)
        {
            if (_open.Task.IsCompleted)
            {
                _open = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            }
        }
    }

    /// <summary>Releases held requests and lets new ones through.</summary>
    public void Open()
    {
        TaskCompletionSource<bool> gate;
        lock (_sync)
        {
            gate = _open;
        }

        gate.TrySetResult(true);
    }

    protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
    {
        Task gate;
        lock (_sync)
        {
            gate = _open.Task;
        }

        if (!gate.IsCompleted)
        {
            var cancelled = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            using (cancellationToken.Register(static state => ((TaskCompletionSource<bool>)state!).TrySetResult(true), cancelled))
            {
                await Task.WhenAny(gate, cancelled.Task).ConfigureAwait(false);
            }

            cancellationToken.ThrowIfCancellationRequested();
        }

        return await base.SendAsync(request, cancellationToken).ConfigureAwait(false);
    }
}

/// <summary>Maps order wire fields (snapshot rows and envelope payloads) onto <see cref="OrderRecord"/>.</summary>
public static class OrderJson
{
    /// <summary>Parses an envelope payload; returns <see langword="null"/> when it is missing or not an object.</summary>
    public static Dictionary<string, object?>? ParsePayload(string? payloadJson)
    {
        if (string.IsNullOrWhiteSpace(payloadJson))
        {
            return null;
        }

        try
        {
            return DemoJson.Parse(payloadJson!) as Dictionary<string, object?>;
        }
        catch (FormatException)
        {
            return null;
        }
    }

    /// <summary>Copies every present field of <paramref name="fields"/> onto <paramref name="record"/> (partial patch semantics).</summary>
    public static void Apply(OrderRecord record, Dictionary<string, object?> fields)
    {
        if (record == null)
        {
            throw new ArgumentNullException(nameof(record));
        }

        if (fields == null)
        {
            throw new ArgumentNullException(nameof(fields));
        }

        string? text = DemoJson.GetString(fields, "code");
        if (text != null)
        {
            record.Code = text;
        }

        text = DemoJson.GetString(fields, "customer");
        if (text != null)
        {
            record.Customer = text;
        }

        text = DemoJson.GetString(fields, "warehouse");
        if (text != null)
        {
            record.Warehouse = text;
        }

        text = DemoJson.GetString(fields, "status");
        if (text != null)
        {
            record.Status = text;
        }

        long? quantity = DemoJson.GetInt64(fields, "quantity");
        if (quantity.HasValue)
        {
            record.Quantity = (int)Math.Max(int.MinValue, Math.Min(int.MaxValue, quantity.Value));
        }

        decimal? amount = DemoJson.GetDecimal(fields, "amount");
        if (amount.HasValue)
        {
            record.Amount = amount.Value;
        }

        long? version = DemoJson.GetInt64(fields, "version");
        if (version.HasValue)
        {
            record.Version = version.Value;
        }

        text = DemoJson.GetString(fields, "updatedUtc");
        if (text != null
            && DateTimeOffset.TryParse(text, CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal, out DateTimeOffset updated))
        {
            record.UpdatedTime = updated.LocalDateTime;
        }
    }
}

/// <summary>
/// Minimal RFC 8259 JSON reader. Produces <see cref="Dictionary{TKey,TValue}"/> (ordinal keys) for objects,
/// <see cref="List{T}"/> for arrays, <see cref="string"/>, <see cref="decimal"/> (or <see cref="double"/> when out of
/// decimal range), <see cref="bool"/>, and <see langword="null"/>.
/// </summary>
public static class DemoJson
{
    private const int MaxDepth = 64;

    /// <exception cref="FormatException">The text is not a single valid JSON value.</exception>
    public static object? Parse(string json)
    {
        if (json == null)
        {
            throw new ArgumentNullException(nameof(json));
        }

        int index = 0;
        SkipWhitespace(json, ref index);
        object? value = ReadValue(json, ref index, 0);
        SkipWhitespace(json, ref index);
        if (index != json.Length)
        {
            throw Error("Unexpected trailing characters", index);
        }

        return value;
    }

    public static string? GetString(Dictionary<string, object?> obj, string name) =>
        obj.TryGetValue(name, out object? value) ? value as string : null;

    public static long? GetInt64(Dictionary<string, object?> obj, string name)
    {
        if (!obj.TryGetValue(name, out object? value))
        {
            return null;
        }

        switch (value)
        {
            case decimal d:
                return d >= long.MinValue && d <= long.MaxValue ? (long)decimal.Truncate(d) : (long?)null;
            case double dbl:
                return dbl >= long.MinValue && dbl <= long.MaxValue ? (long)dbl : (long?)null;
            case string s:
                return long.TryParse(s, NumberStyles.Integer, CultureInfo.InvariantCulture, out long parsed) ? parsed : (long?)null;
            default:
                return null;
        }
    }

    public static decimal? GetDecimal(Dictionary<string, object?> obj, string name)
    {
        if (!obj.TryGetValue(name, out object? value))
        {
            return null;
        }

        switch (value)
        {
            case decimal d:
                return d;
            case double dbl:
                return dbl >= (double)decimal.MinValue && dbl <= (double)decimal.MaxValue ? (decimal)dbl : (decimal?)null;
            case string s:
                return decimal.TryParse(s, NumberStyles.Float, CultureInfo.InvariantCulture, out decimal parsed) ? parsed : (decimal?)null;
            default:
                return null;
        }
    }

    public static double? GetDouble(Dictionary<string, object?> obj, string name)
    {
        if (!obj.TryGetValue(name, out object? value))
        {
            return null;
        }

        switch (value)
        {
            case decimal d:
                return (double)d;
            case double dbl:
                return dbl;
            case string s:
                return double.TryParse(s, NumberStyles.Float, CultureInfo.InvariantCulture, out double parsed) ? parsed : (double?)null;
            default:
                return null;
        }
    }

    private static object? ReadValue(string json, ref int index, int depth)
    {
        if (index >= json.Length)
        {
            throw Error("Unexpected end of input", index);
        }

        char c = json[index];
        switch (c)
        {
            case '{':
                return ReadObject(json, ref index, depth + 1);
            case '[':
                return ReadArray(json, ref index, depth + 1);
            case '"':
                return ReadString(json, ref index);
            case 't':
                ExpectLiteral(json, ref index, "true");
                return true;
            case 'f':
                ExpectLiteral(json, ref index, "false");
                return false;
            case 'n':
                ExpectLiteral(json, ref index, "null");
                return null;
            default:
                if (c == '-' || (c >= '0' && c <= '9'))
                {
                    return ReadNumber(json, ref index);
                }

                throw Error("Unexpected character '" + c + "'", index);
        }
    }

    private static Dictionary<string, object?> ReadObject(string json, ref int index, int depth)
    {
        if (depth > MaxDepth)
        {
            throw Error("Maximum nesting depth exceeded", index);
        }

        var result = new Dictionary<string, object?>(StringComparer.Ordinal);
        index++; // '{'
        SkipWhitespace(json, ref index);
        if (index < json.Length && json[index] == '}')
        {
            index++;
            return result;
        }

        while (true)
        {
            SkipWhitespace(json, ref index);
            if (index >= json.Length || json[index] != '"')
            {
                throw Error("Expected property name", index);
            }

            string name = ReadString(json, ref index);
            SkipWhitespace(json, ref index);
            if (index >= json.Length || json[index] != ':')
            {
                throw Error("Expected ':'", index);
            }

            index++;
            SkipWhitespace(json, ref index);
            result[name] = ReadValue(json, ref index, depth);
            SkipWhitespace(json, ref index);
            if (index >= json.Length)
            {
                throw Error("Unterminated object", index);
            }

            char next = json[index++];
            if (next == '}')
            {
                return result;
            }

            if (next != ',')
            {
                throw Error("Expected ',' or '}'", index - 1);
            }
        }
    }

    private static List<object?> ReadArray(string json, ref int index, int depth)
    {
        if (depth > MaxDepth)
        {
            throw Error("Maximum nesting depth exceeded", index);
        }

        var result = new List<object?>();
        index++; // '['
        SkipWhitespace(json, ref index);
        if (index < json.Length && json[index] == ']')
        {
            index++;
            return result;
        }

        while (true)
        {
            SkipWhitespace(json, ref index);
            result.Add(ReadValue(json, ref index, depth));
            SkipWhitespace(json, ref index);
            if (index >= json.Length)
            {
                throw Error("Unterminated array", index);
            }

            char next = json[index++];
            if (next == ']')
            {
                return result;
            }

            if (next != ',')
            {
                throw Error("Expected ',' or ']'", index - 1);
            }
        }
    }

    private static string ReadString(string json, ref int index)
    {
        index++; // opening quote
        StringBuilder? sb = null;
        int runStart = index;
        while (index < json.Length)
        {
            char c = json[index];
            if (c == '"')
            {
                string tail = json.Substring(runStart, index - runStart);
                index++;
                return sb == null ? tail : sb.Append(tail).ToString();
            }

            if (c < 0x20)
            {
                throw Error("Control character in string", index);
            }

            if (c != '\\')
            {
                index++;
                continue;
            }

            sb ??= new StringBuilder();
            sb.Append(json, runStart, index - runStart);
            index++;
            if (index >= json.Length)
            {
                break;
            }

            char esc = json[index++];
            switch (esc)
            {
                case '"': sb.Append('"'); break;
                case '\\': sb.Append('\\'); break;
                case '/': sb.Append('/'); break;
                case 'b': sb.Append('\b'); break;
                case 'f': sb.Append('\f'); break;
                case 'n': sb.Append('\n'); break;
                case 'r': sb.Append('\r'); break;
                case 't': sb.Append('\t'); break;
                case 'u':
                    if (index + 4 > json.Length
                        || !int.TryParse(json.Substring(index, 4), NumberStyles.AllowHexSpecifier, CultureInfo.InvariantCulture, out int code))
                    {
                        throw Error("Invalid \\u escape", index);
                    }

                    sb.Append((char)code);
                    index += 4;
                    break;
                default:
                    throw Error("Invalid escape '\\" + esc + "'", index - 1);
            }

            runStart = index;
        }

        throw Error("Unterminated string", index);
    }

    private static object ReadNumber(string json, ref int index)
    {
        int start = index;
        if (json[index] == '-')
        {
            index++;
        }

        if (index >= json.Length || !IsDigit(json[index]))
        {
            throw Error("Invalid number", start);
        }

        if (json[index] == '0')
        {
            index++;
        }
        else
        {
            while (index < json.Length && IsDigit(json[index]))
            {
                index++;
            }
        }

        if (index < json.Length && json[index] == '.')
        {
            index++;
            if (index >= json.Length || !IsDigit(json[index]))
            {
                throw Error("Invalid fraction", index);
            }

            while (index < json.Length && IsDigit(json[index]))
            {
                index++;
            }
        }

        if (index < json.Length && (json[index] == 'e' || json[index] == 'E'))
        {
            index++;
            if (index < json.Length && (json[index] == '+' || json[index] == '-'))
            {
                index++;
            }

            if (index >= json.Length || !IsDigit(json[index]))
            {
                throw Error("Invalid exponent", index);
            }

            while (index < json.Length && IsDigit(json[index]))
            {
                index++;
            }
        }

        string text = json.Substring(start, index - start);
        if (decimal.TryParse(text, NumberStyles.Float, CultureInfo.InvariantCulture, out decimal d))
        {
            return d;
        }

        return double.Parse(text, NumberStyles.Float, CultureInfo.InvariantCulture);
    }

    private static void ExpectLiteral(string json, ref int index, string literal)
    {
        if (string.CompareOrdinal(json, index, literal, 0, literal.Length) != 0)
        {
            throw Error("Invalid literal", index);
        }

        index += literal.Length;
    }

    private static void SkipWhitespace(string json, ref int index)
    {
        while (index < json.Length)
        {
            char c = json[index];
            if (c != ' ' && c != '\t' && c != '\n' && c != '\r')
            {
                return;
            }

            index++;
        }
    }

    private static bool IsDigit(char c) => c >= '0' && c <= '9';

    private static FormatException Error(string message, int index) =>
        new FormatException(message + " at position " + index.ToString(CultureInfo.InvariantCulture) + ".");
}
