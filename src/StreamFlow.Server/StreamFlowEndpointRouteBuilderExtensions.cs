using System;
using System.Buffers;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.IO.Pipelines;
using System.Linq;
using System.Security.Claims;
using System.Text.Json;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Http.Features;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Primitives;
using StreamFlow.Abstractions;

namespace StreamFlow.Server;

/// <summary>
/// Maps the StreamFlow HTTP endpoints: <c>POST /ticket</c>, <c>GET /stream</c>, and <c>POST /sessions/{connId}/subs</c>.
/// </summary>
public static class StreamFlowEndpointRouteBuilderExtensions
{
    /// <summary>Maximum number of topics accepted in a single request.</summary>
    public const int MaxTopicsPerRequest = 256;

    private const string AnonymousUserId = "anonymous";

    private static readonly string[] s_userIdClaimTypes =
    {
        ClaimTypes.NameIdentifier,
        "sub",
        "oid",
        "http://schemas.microsoft.com/identity/claims/objectidentifier",
        "client_id",
        "azp",
        "appid"
    };

    private static readonly JsonSerializerOptions s_json = new(JsonSerializerDefaults.Web);

    /// <summary>
    /// Maps the StreamFlow endpoints under <paramref name="prefix"/> (defaults to <see cref="StreamFlowServerOptions.RoutePrefix"/>).
    /// Requires <c>AddStreamFlow()</c>.
    /// </summary>
    /// <returns>The route group, so conventions (CORS, rate limiting, …) can be applied.</returns>
    public static RouteGroupBuilder MapStreamFlow(this IEndpointRouteBuilder endpoints, string? prefix = null)
    {
        ArgumentNullException.ThrowIfNull(endpoints);

        IServiceProvider sp = endpoints.ServiceProvider;
        StreamFlowServerOptions options = sp.GetRequiredService<StreamFlowServerOptions>();
        var deps = new Dependencies(
            sp.GetRequiredService<StreamBroker>(),
            options,
            sp.GetRequiredService<IStreamTicketStore>(),
            sp.GetRequiredService<StreamFlowMetrics>(),
            new KeyedRateLimiter(options.TicketRateLimitBurst, options.TicketRateLimitPerMinute / 60.0),
            new KeyedRateLimiter(options.SubsRateLimitBurst, options.SubsRateLimitPerMinute / 60.0));

        RouteGroupBuilder group = endpoints.MapGroup(NormalizePrefix(prefix ?? deps.Options.RoutePrefix));
        group.MapPost("/ticket", http => HandleTicketAsync(http, deps));
        group.MapGet("/stream", http => HandleStreamAsync(http, deps));
        group.MapPost("/sessions/{connId}/subs", http => HandleSubsAsync(http, deps));
        return group;
    }

    /// <summary>
    /// Builds a <see cref="StreamAuthContext"/> from a principal. Authenticated principals are identified by the first
    /// non-empty claim among <c>NameIdentifier</c>, <c>sub</c>, <c>oid</c>, the Entra object id, <c>client_id</c>,
    /// <c>azp</c>, <c>appid</c>, then <c>Identity.Name</c>. An authenticated principal is never collapsed to
    /// <c>"anonymous"</c>: if no identifier exists, <see langword="null"/> is returned and the caller must be rejected.
    /// </summary>
    public static StreamAuthContext? ExtractAuthContext(ClaimsPrincipal? user)
    {
        if (user?.Identity is not { IsAuthenticated: true } identity)
        {
            return new StreamAuthContext(AnonymousUserId, isAuthenticated: false);
        }

        string? userId = null;
        foreach (string claimType in s_userIdClaimTypes)
        {
            string? value = user.FindFirst(claimType)?.Value;
            if (!string.IsNullOrWhiteSpace(value))
            {
                userId = value;
                break;
            }
        }

        if (userId is null && !string.IsNullOrWhiteSpace(identity.Name))
        {
            userId = identity.Name;
        }

        if (userId is null)
        {
            return null;
        }

        var claims = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (Claim claim in user.Claims)
        {
            claims.TryAdd(claim.Type, claim.Value);
        }

        return new StreamAuthContext(userId, isAuthenticated: true, claims);
    }

    private static async Task HandleTicketAsync(HttpContext http, Dependencies deps)
    {
        StreamAuthContext? auth = ResolveCallerAuth(http, deps.Options);
        if (auth is null)
        {
            http.Response.StatusCode = StatusCodes.Status401Unauthorized;
            return;
        }

        if (IsRateLimited(http, auth, deps.TicketLimiter))
        {
            return;
        }

        StreamTicket ticket = await deps.Tickets.IssueAsync(auth, http.RequestAborted).ConfigureAwait(false);
        http.Response.Headers.CacheControl = "no-store";
        await http.Response.WriteAsJsonAsync(new TicketResponse(ticket.Ticket, ticket.ExpiresAtUtc), s_json, http.RequestAborted)
            .ConfigureAwait(false);
    }

    private static async Task HandleStreamAsync(HttpContext http, Dependencies deps)
    {
        CancellationToken ct = http.RequestAborted;

        StreamAuthContext? auth = await ResolveStreamAuthAsync(http, deps, ct).ConfigureAwait(false);
        if (auth is null)
        {
            http.Response.StatusCode = StatusCodes.Status401Unauthorized;
            return;
        }

        if (!TryParseInitialSubscriptions(http.Request, out List<TopicSubscribeItem> items, out string? error))
        {
            http.Response.StatusCode = StatusCodes.Status400BadRequest;
            await http.Response.WriteAsync(error!, ct).ConfigureAwait(false);
            return;
        }

        StreamSession session = deps.Broker.CreateSession(auth);
        try
        {
            HttpResponse response = http.Response;
            response.StatusCode = StatusCodes.Status200OK;
            response.ContentType = StreamFrameConstants.EventStreamContentType;
            response.Headers.CacheControl = "no-cache, no-transform";
            response.Headers[StreamFrameConstants.AccelBufferingHeader] = "no";
            http.Features.Get<IHttpResponseBodyFeature>()?.DisableBuffering();

            session.AttachOutput(response.BodyWriter);

            int heartbeatMs = (int)deps.Options.HeartbeatInterval.TotalMilliseconds;
            byte[] connected = SseFrameSerializer.FormatConnectedFrame(session.ConnId, heartbeatMs);
            await session.WriteFrameAsync(connected, ct).ConfigureAwait(false);
            deps.Metrics.AddBytesWritten(connected.Length);

            if (items.Count > 0)
            {
                await deps.Broker.SubscribeSessionAsync(session.ConnId, auth, items, ct).ConfigureAwait(false);
            }

            await PumpAsync(session, response.BodyWriter, deps, ct).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            // Client disconnected.
        }
        catch (IOException) when (ct.IsCancellationRequested)
        {
            // Client disconnected mid-write.
        }
        finally
        {
            deps.Broker.RemoveSession(session.ConnId);
        }
    }

    private static async Task PumpAsync(StreamSession session, PipeWriter output, Dependencies deps, CancellationToken ct)
    {
        ChannelReader<SerializedStreamFrame> reader = session.Reader;
        TimeSpan heartbeat = deps.Options.HeartbeatInterval;
        int maxBatchFrames = deps.Options.MaxFlushBatchFrames;
        long maxBatchBytes = deps.Options.MaxFlushBatchBytes;
        Task<bool>? readTask = null;
        Task? heartbeatTask = null;

        while (!ct.IsCancellationRequested)
        {
            // Cap each batch so huge bursts flush progressively while normal bursts still flush in one syscall.
            long batchBytes = 0;
            int batchFrames = 0;
            while (batchFrames < maxBatchFrames
                   && batchBytes < maxBatchBytes
                   && !session.IsOverflowed
                   && reader.TryRead(out SerializedStreamFrame? frame))
            {
                output.Write(frame.SseBytes.AsSpan());
                batchBytes += frame.SseBytes.Length;
                batchFrames++;
            }

            if (session.IsOverflowed)
            {
                await WriteOverflowResyncAsync(session, output, deps, ct).ConfigureAwait(false);
                return;
            }

            if (batchBytes > 0)
            {
                FlushResult flush = await output.FlushAsync(ct).ConfigureAwait(false);
                deps.Metrics.AddBytesWritten(batchBytes);
                if (flush.IsCompleted || flush.IsCanceled)
                {
                    return;
                }

                if (batchFrames >= maxBatchFrames || batchBytes >= maxBatchBytes)
                {
                    // Batch was capped; more frames are likely queued, so drain again without waiting.
                    continue;
                }
            }

            readTask ??= reader.WaitToReadAsync(ct).AsTask();
            heartbeatTask ??= Task.Delay(heartbeat, ct);

            Task completed = await Task.WhenAny(readTask, heartbeatTask).ConfigureAwait(false);
            if (completed == readTask)
            {
                Task<bool> finished = readTask;
                readTask = null;
                if (await finished.ConfigureAwait(false))
                {
                    continue;
                }

                // Channel completed: overflow (resync) or session closed.
                if (session.IsOverflowed)
                {
                    await WriteOverflowResyncAsync(session, output, deps, ct).ConfigureAwait(false);
                }

                return;
            }

            heartbeatTask = null;
            if (ct.IsCancellationRequested)
            {
                return;
            }

            output.Write(SseFrameSerializer.HeartbeatBytes.AsSpan());
            FlushResult hb = await output.FlushAsync(ct).ConfigureAwait(false);
            deps.Metrics.AddBytesWritten(SseFrameSerializer.HeartbeatBytes.Length);
            if (hb.IsCompleted || hb.IsCanceled)
            {
                return;
            }
        }
    }

    private static async Task WriteOverflowResyncAsync(StreamSession session, PipeWriter output, Dependencies deps, CancellationToken ct)
    {
        long bytes = 0;
        foreach (SerializedStreamFrame frame in deps.Broker.CreateOverflowResyncFrames(session))
        {
            output.Write(frame.SseBytes.AsSpan());
            bytes += frame.SseBytes.Length;
        }

        if (bytes > 0)
        {
            await output.FlushAsync(ct).ConfigureAwait(false);
            deps.Metrics.AddBytesWritten(bytes);
        }
    }

    private static async Task HandleSubsAsync(HttpContext http, Dependencies deps)
    {
        CancellationToken ct = http.RequestAborted;

        StreamAuthContext? auth = ResolveCallerAuth(http, deps.Options);
        if (auth is null)
        {
            http.Response.StatusCode = StatusCodes.Status401Unauthorized;
            return;
        }

        if (IsRateLimited(http, auth, deps.SubsLimiter))
        {
            return;
        }

        string? connId = http.Request.RouteValues["connId"] as string;
        if (string.IsNullOrWhiteSpace(connId))
        {
            http.Response.StatusCode = StatusCodes.Status404NotFound;
            return;
        }

        List<TopicSubscribeItem> add;
        List<string> remove;
        try
        {
            using JsonDocument document = await JsonDocument.ParseAsync(http.Request.Body, default, ct).ConfigureAwait(false);
            if (!TryParseSubsBody(document.RootElement, out add, out remove, out string? parseError))
            {
                await WriteBadRequestAsync(http, parseError!, ct).ConfigureAwait(false);
                return;
            }
        }
        catch (JsonException)
        {
            await WriteBadRequestAsync(http, "Request body must be valid JSON.", ct).ConfigureAwait(false);
            return;
        }

        if (remove.Count > 0)
        {
            SubscribeStatus removeStatus = await deps.Broker.UnsubscribeSessionAsync(connId, auth, remove, ct).ConfigureAwait(false);
            if (removeStatus != SubscribeStatus.Ok)
            {
                http.Response.StatusCode = ToStatusCode(removeStatus);
                return;
            }
        }

        (SubscribeStatus status, IReadOnlyList<TopicSubscribeResult> results) =
            await deps.Broker.SubscribeSessionAsync(connId, auth, add, ct).ConfigureAwait(false);
        if (status != SubscribeStatus.Ok)
        {
            http.Response.StatusCode = ToStatusCode(status);
            return;
        }

        http.Response.Headers.CacheControl = "no-store";
        await http.Response.WriteAsJsonAsync(new SubsResponse(results), s_json, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Applies <paramref name="limiter"/> keyed by user id (authenticated) or client IP (anonymous). When rejected, writes
    /// <c>429</c> with <c>Retry-After</c> and returns <see langword="true"/>.
    /// </summary>
    private static bool IsRateLimited(HttpContext http, StreamAuthContext auth, KeyedRateLimiter limiter)
    {
        if (!limiter.IsEnabled)
        {
            return false;
        }

        string key = auth.IsAuthenticated
            ? auth.UserId
            : "ip:" + (http.Connection.RemoteIpAddress?.ToString() ?? "unknown");
        if (limiter.TryAcquire(key, out TimeSpan retryAfter))
        {
            return false;
        }

        int seconds = retryAfter >= TimeSpan.FromSeconds(int.MaxValue)
            ? int.MaxValue
            : Math.Max(1, (int)Math.Ceiling(retryAfter.TotalSeconds));
        http.Response.StatusCode = StatusCodes.Status429TooManyRequests;
        http.Response.Headers.RetryAfter = seconds.ToString(CultureInfo.InvariantCulture);
        return true;
    }

    private static int ToStatusCode(SubscribeStatus status) => status switch
    {
        SubscribeStatus.NotFound => StatusCodes.Status404NotFound,
        SubscribeStatus.Forbidden => StatusCodes.Status403Forbidden,
        _ => StatusCodes.Status200OK
    };

    private static Task WriteBadRequestAsync(HttpContext http, string message, CancellationToken ct)
    {
        http.Response.StatusCode = StatusCodes.Status400BadRequest;
        return http.Response.WriteAsJsonAsync(new ErrorResponse(message), s_json, ct);
    }

    /// <summary>Resolves the caller for ticket/subscription endpoints. Returns <see langword="null"/> when the caller must get 401.</summary>
    private static StreamAuthContext? ResolveCallerAuth(HttpContext http, StreamFlowServerOptions options)
    {
        StreamAuthContext? auth = ExtractAuthContext(http.User);
        if (auth is null)
        {
            return null;
        }

        return auth.IsAuthenticated || options.AllowAnonymous ? auth : null;
    }

    private static async ValueTask<StreamAuthContext?> ResolveStreamAuthAsync(HttpContext http, Dependencies deps, CancellationToken ct)
    {
        StringValues ticket = http.Request.Query["ticket"];
        if (!StringValues.IsNullOrEmpty(ticket))
        {
            // A presented ticket is always redeemed (single use); invalid, reused, or expired tickets yield 401.
            return ticket.Count == 1
                ? await deps.Tickets.RedeemAsync(ticket.ToString(), ct).ConfigureAwait(false)
                : null;
        }

        return ResolveCallerAuth(http, deps.Options);
    }

    private static bool TryParseInitialSubscriptions(HttpRequest request, out List<TopicSubscribeItem> items, out string? error)
    {
        items = new List<TopicSubscribeItem>();
        error = null;

        var order = new List<string>();
        var cursors = new Dictionary<string, StreamCursor>(StringComparer.Ordinal);

        foreach (string? raw in request.Query["topics"])
        {
            if (raw is null)
            {
                continue;
            }

            foreach (string part in raw.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
            {
                if (!order.Contains(part, StringComparer.Ordinal))
                {
                    order.Add(part);
                }
            }
        }

        foreach (string? raw in request.Query["cursors"])
        {
            if (raw is null)
            {
                continue;
            }

            foreach (string part in raw.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
            {
                if (!TryParseCursorEntry(part, out string topic, out StreamCursor cursor))
                {
                    error = $"Invalid cursor entry '{part}'. Expected 'topic|epoch|seq' or 'topic:epoch:seq'.";
                    return false;
                }

                cursors[topic] = cursor;
                if (!order.Contains(topic, StringComparer.Ordinal))
                {
                    order.Add(topic);
                }
            }
        }

        if (order.Count > MaxTopicsPerRequest)
        {
            error = $"At most {MaxTopicsPerRequest} topics may be requested.";
            return false;
        }

        // Last-Event-ID is unambiguous only for a single topic without an explicit cursor.
        if (order.Count == 1 && !cursors.ContainsKey(order[0])
            && StreamCursor.TryParse(request.Headers[StreamFrameConstants.LastEventIdHeader].ToString(), out StreamCursor lastEvent))
        {
            cursors[order[0]] = lastEvent;
        }

        foreach (string topic in order)
        {
            items.Add(cursors.TryGetValue(topic, out StreamCursor c)
                ? new TopicSubscribeItem(topic, c.Epoch, c.Seq)
                : new TopicSubscribeItem(topic));
        }

        return true;
    }

    private static bool TryParseCursorEntry(string entry, out string topic, out StreamCursor cursor)
    {
        topic = string.Empty;
        cursor = default;

        char separator = entry.Contains('|', StringComparison.Ordinal) ? '|' : ':';
        int seqSep = entry.LastIndexOf(separator);
        if (seqSep <= 0)
        {
            return false;
        }

        int epochSep = entry.LastIndexOf(separator, seqSep - 1);
        if (epochSep <= 0)
        {
            return false;
        }

        string t = entry.Substring(0, epochSep).Trim();
        string epoch = entry.Substring(epochSep + 1, seqSep - epochSep - 1).Trim();
        string seqText = entry.Substring(seqSep + 1).Trim();
        if (t.Length == 0 || epoch.Length == 0
            || !long.TryParse(seqText, NumberStyles.None, CultureInfo.InvariantCulture, out long seq))
        {
            return false;
        }

        topic = t;
        cursor = new StreamCursor(epoch, seq);
        return true;
    }

    private static bool TryParseSubsBody(JsonElement root, out List<TopicSubscribeItem> add, out List<string> remove, out string? error)
    {
        add = new List<TopicSubscribeItem>();
        remove = new List<string>();
        error = null;

        if (root.ValueKind != JsonValueKind.Object)
        {
            error = "Request body must be a JSON object.";
            return false;
        }

        if (TryGetPropertyIgnoreCase(root, "add", out JsonElement addElement) && addElement.ValueKind != JsonValueKind.Null)
        {
            if (addElement.ValueKind != JsonValueKind.Array)
            {
                error = "'add' must be an array.";
                return false;
            }

            foreach (JsonElement entry in addElement.EnumerateArray())
            {
                if (entry.ValueKind == JsonValueKind.String)
                {
                    string? topic = entry.GetString();
                    if (string.IsNullOrWhiteSpace(topic))
                    {
                        error = "Topic must not be empty.";
                        return false;
                    }

                    add.Add(new TopicSubscribeItem(topic.Trim()));
                    continue;
                }

                if (entry.ValueKind != JsonValueKind.Object)
                {
                    error = "'add' entries must be strings or objects.";
                    return false;
                }

                if (!TryGetPropertyIgnoreCase(entry, "topic", out JsonElement topicElement)
                    || topicElement.ValueKind != JsonValueKind.String
                    || string.IsNullOrWhiteSpace(topicElement.GetString()))
                {
                    error = "'add[].topic' must be a non-empty string.";
                    return false;
                }

                string? sinceEpoch = null;
                if (TryGetPropertyIgnoreCase(entry, "sinceEpoch", out JsonElement epochElement) && epochElement.ValueKind != JsonValueKind.Null)
                {
                    if (epochElement.ValueKind != JsonValueKind.String)
                    {
                        error = "'add[].sinceEpoch' must be a string.";
                        return false;
                    }

                    sinceEpoch = epochElement.GetString();
                }

                long? sinceSeq = null;
                if (TryGetPropertyIgnoreCase(entry, "sinceSeq", out JsonElement seqElement) && seqElement.ValueKind != JsonValueKind.Null)
                {
                    if (seqElement.ValueKind == JsonValueKind.Number && seqElement.TryGetInt64(out long seqNumber) && seqNumber >= 0)
                    {
                        sinceSeq = seqNumber;
                    }
                    else if (seqElement.ValueKind == JsonValueKind.String
                             && long.TryParse(seqElement.GetString(), NumberStyles.None, CultureInfo.InvariantCulture, out long seqText))
                    {
                        sinceSeq = seqText;
                    }
                    else
                    {
                        error = "'add[].sinceSeq' must be a non-negative integer.";
                        return false;
                    }
                }

                add.Add(new TopicSubscribeItem(topicElement.GetString()!.Trim(), sinceEpoch, sinceSeq));
            }
        }

        if (TryGetPropertyIgnoreCase(root, "remove", out JsonElement removeElement) && removeElement.ValueKind != JsonValueKind.Null)
        {
            if (removeElement.ValueKind != JsonValueKind.Array)
            {
                error = "'remove' must be an array of strings.";
                return false;
            }

            foreach (JsonElement entry in removeElement.EnumerateArray())
            {
                if (entry.ValueKind != JsonValueKind.String || string.IsNullOrWhiteSpace(entry.GetString()))
                {
                    error = "'remove' must be an array of non-empty strings.";
                    return false;
                }

                remove.Add(entry.GetString()!.Trim());
            }
        }

        if (add.Count + remove.Count > MaxTopicsPerRequest)
        {
            error = $"At most {MaxTopicsPerRequest} topics may be changed per request.";
            return false;
        }

        return true;
    }

    private static bool TryGetPropertyIgnoreCase(JsonElement element, string name, out JsonElement value)
    {
        if (element.TryGetProperty(name, out value))
        {
            return true;
        }

        foreach (JsonProperty property in element.EnumerateObject())
        {
            if (string.Equals(property.Name, name, StringComparison.OrdinalIgnoreCase))
            {
                value = property.Value;
                return true;
            }
        }

        value = default;
        return false;
    }

    private static string NormalizePrefix(string prefix)
    {
        string trimmed = prefix.Trim().TrimEnd('/');
        if (trimmed.Length == 0)
        {
            return "/";
        }

        return trimmed[0] == '/' ? trimmed : "/" + trimmed;
    }

    private sealed record Dependencies(
        StreamBroker Broker,
        StreamFlowServerOptions Options,
        IStreamTicketStore Tickets,
        StreamFlowMetrics Metrics,
        KeyedRateLimiter TicketLimiter,
        KeyedRateLimiter SubsLimiter);

    private sealed record TicketResponse(string Ticket, DateTimeOffset ExpiresAtUtc);

    private sealed record SubsResponse(IReadOnlyList<TopicSubscribeResult> Results);

    private sealed record ErrorResponse(string Error);
}
