using System;
using System.Net;
using System.Net.Http;
using System.Threading;
using System.Threading.Tasks;
using StreamFlow.Abstractions;

namespace StreamFlow.Client;

/// <summary>
/// Connection lifecycle states reported by <see cref="SseStreamClient"/>.
/// </summary>
public enum StreamConnectionState
{
    Disconnected = 0,
    Connecting = 1,
    Connected = 2,
    Reconnecting = 3,
    Disposed = 4
}

/// <summary>
/// Options for <see cref="SseStreamClient"/>.
/// </summary>
public sealed class StreamClientOptions
{
    /// <summary>Fallback watchdog timeout when neither <see cref="HeartbeatTimeout"/> nor a server heartbeat is known (2.5 x 15 s).</summary>
    public static readonly TimeSpan DefaultHeartbeatTimeout = TimeSpan.FromSeconds(37.5);

    /// <summary>Server base address (required), e.g. <c>https://host/app/</c>.</summary>
    public Uri BaseUri { get; set; } = null!;

    /// <summary>Route prefix of the StreamFlow endpoints. Default <c>"/rt"</c>.</summary>
    public string RoutePrefix { get; set; } = StreamFrameConstants.DefaultRoutePrefix;

    /// <summary>Path of the SSE endpoint relative to <see cref="RoutePrefix"/>. Default <c>"/stream"</c>.</summary>
    public string StreamPath { get; set; } = "/stream";

    /// <summary>
    /// Supplies the bearer token for every request. The token is always sent via the
    /// <c>Authorization: Bearer</c> header and never placed in the query string.
    /// </summary>
    public Func<CancellationToken, Task<string?>>? AccessTokenProvider { get; set; }

    /// <summary>Optional handler (e.g. <c>TestServer.CreateHandler()</c> or a proxy handler). Not disposed by the client.</summary>
    public HttpMessageHandler? HttpMessageHandler { get; set; }

    /// <summary>
    /// Watchdog timeout. When <see langword="null"/>, defaults to <c>2.5 x heartbeatMs</c> advertised by the server
    /// handshake, falling back to <see cref="DefaultHeartbeatTimeout"/> (37.5 s).
    /// </summary>
    public TimeSpan? HeartbeatTimeout { get; set; }

    /// <summary>First reconnect delay (before jitter). Default 250 ms.</summary>
    public TimeSpan InitialReconnectDelay { get; set; } = TimeSpan.FromMilliseconds(250);

    /// <summary>Upper bound of the reconnect delay. Default 15 s.</summary>
    public TimeSpan MaxReconnectDelay { get; set; } = TimeSpan.FromSeconds(15);

    /// <summary>Minimum per-host connection limit enforced on <c>net462</c>. Default 16.</summary>
    public int MinConnectionLimit { get; set; } = 16;

    /// <summary>Reconnect automatically after a dropped connection. Default <see langword="true"/>.</summary>
    public bool AutoReconnect { get; set; } = true;

    /// <summary>
    /// Watch OS network notifications (availability / address changes) and call
    /// <see cref="SseStreamClient.TriggerReconnectNow"/> so a stale socket is replaced immediately instead of waiting for
    /// the heartbeat watchdog. Default <see langword="true"/>.
    /// </summary>
    public bool ReconnectOnNetworkChange { get; set; } = true;

    /// <summary>Debounce window for network change notifications (clamped to at least 50 ms). Default 300 ms.</summary>
    public TimeSpan NetworkChangeDebounce { get; set; } = StreamNetworkWatcher.DefaultDebounce;

    internal void Validate()
    {
        if (BaseUri == null)
        {
            throw new ArgumentException("BaseUri is required.", nameof(BaseUri));
        }

        if (!BaseUri.IsAbsoluteUri)
        {
            throw new ArgumentException("BaseUri must be absolute.", nameof(BaseUri));
        }

        if (HeartbeatTimeout.HasValue && HeartbeatTimeout.Value <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(HeartbeatTimeout), "HeartbeatTimeout must be positive.");
        }

        if (InitialReconnectDelay < TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(InitialReconnectDelay));
        }

        if (MaxReconnectDelay < InitialReconnectDelay)
        {
            throw new ArgumentOutOfRangeException(nameof(MaxReconnectDelay), "MaxReconnectDelay must be >= InitialReconnectDelay.");
        }

        if (MinConnectionLimit < 1)
        {
            throw new ArgumentOutOfRangeException(nameof(MinConnectionLimit));
        }

        if (ReconnectOnNetworkChange && NetworkChangeDebounce <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(NetworkChangeDebounce), "NetworkChangeDebounce must be positive.");
        }
    }
}

/// <summary>
/// Non-success HTTP status returned by a StreamFlow endpoint.
/// </summary>
public sealed class StreamFlowHttpException : HttpRequestException
{
    public StreamFlowHttpException(HttpStatusCode statusCode, string message)
#if NET5_0_OR_GREATER
        : base(message, null, statusCode)
#else
        : base(message)
#endif
    {
        ResponseStatusCode = statusCode;
    }

    /// <summary>The HTTP status code returned by the server (available on every target framework).</summary>
    public HttpStatusCode ResponseStatusCode { get; }
}
