using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Net;
using System.Net.Http;
using System.Net.Http.Headers;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using StreamFlow.Abstractions;

namespace StreamFlow.Client;

/// <summary>
/// Resilient Server-Sent Events client for StreamFlow: bearer-header auth, epoch:seq resume, exponential backoff
/// with jitter, and a watchdog that force-closes half-open sockets (required on <c>net462</c>, where
/// <c>NetworkStream.ReadAsync</c> ignores the <see cref="CancellationToken"/>).
/// </summary>
/// <remarks>
/// Callbacks are invoked on a thread-pool thread (the stream reader). Exceptions thrown by callbacks are routed to
/// <see cref="OnError"/> and never tear down the connection.
/// </remarks>
public sealed class SseStreamClient : IDisposable
{
    private const string JsonMediaType = "application/json";

    private readonly StreamClientOptions _options;
    private readonly HttpClient _http;
    private readonly object _sync = new object();
    private readonly Dictionary<string, StreamCursor?> _topics = new Dictionary<string, StreamCursor?>(StringComparer.Ordinal);
    private readonly CancellationTokenSource _lifetimeCts = new CancellationTokenSource();
    private readonly Random _random = new Random();

    private CancellationTokenSource? _loopCts;
    private Task? _loopTask;
    private TaskCompletionSource<bool>? _connectedWaiter;
    private StreamConnectionState _state = StreamConnectionState.Disconnected;
    private string? _connId;
    private long _watchdogTimeoutTicks;
    private int _disposed;

    // TriggerReconnectNow plumbing (all guarded by _sync except the request flag).
    private CancellationTokenSource? _backoffInterruptCts;
    private CancellationTokenSource? _attemptCts;
    private WatchdogState? _activeWatchdog;
    private int _reconnectNowRequested;
    private readonly StreamNetworkWatcher? _networkWatcher;

    public SseStreamClient(StreamClientOptions options)
    {
        _options = options ?? throw new ArgumentNullException(nameof(options));
        options.Validate();

        Hardening = Net462HttpHardening.EnsureHostDefaults(options.BaseUri, options.MinConnectionLimit);

        _http = options.HttpMessageHandler != null
            ? new HttpClient(options.HttpMessageHandler, disposeHandler: false)
            : new HttpClient();
        _http.Timeout = Timeout.InfiniteTimeSpan;
        _watchdogTimeoutTicks = (options.HeartbeatTimeout ?? StreamClientOptions.DefaultHeartbeatTimeout).Ticks;

        if (options.ReconnectOnNetworkChange)
        {
            _networkWatcher = new StreamNetworkWatcher(options.NetworkChangeDebounce);
            _networkWatcher.NetworkChanged += OnNetworkChanged;
        }
    }

    /// <summary>Network watcher hooked when <see cref="StreamClientOptions.ReconnectOnNetworkChange"/> is enabled.</summary>
    internal StreamNetworkWatcher? NetworkWatcher => _networkWatcher;

    /// <summary>Raised for every received data envelope (including <see cref="StreamOp.Resync"/>).</summary>
    public Action<StreamEnvelope>? OnEnvelope { get; set; }

    /// <summary>Raised with the topic name when the server requires a snapshot reload.</summary>
    public Action<string>? OnResyncRequired { get; set; }

    /// <summary>Raised on every connection state transition.</summary>
    public Action<StreamConnectionState>? OnStateChanged { get; set; }

    /// <summary>Raised for transport, protocol, and callback errors.</summary>
    public Action<Exception>? OnError { get; set; }

    /// <summary>Result of the host hardening applied at construction.</summary>
    public HttpHardeningResult Hardening { get; }

    /// <summary>Connection id from the latest <c>connected</c> handshake; <see langword="null"/> while not connected.</summary>
    public string? ConnId
    {
        get
        {
            lock (_sync)
            {
                return _connId;
            }
        }
    }

    /// <summary>Current connection state.</summary>
    public StreamConnectionState State
    {
        get
        {
            lock (_sync)
            {
                return _state;
            }
        }
    }

    /// <summary>Watchdog timeout currently in effect.</summary>
    public TimeSpan CurrentWatchdogTimeout => TimeSpan.FromTicks(Interlocked.Read(ref _watchdogTimeoutTicks));

    /// <summary>Snapshot of locally tracked topics.</summary>
    public IReadOnlyList<string> SubscribedTopics
    {
        get
        {
            lock (_sync)
            {
                return new List<string>(_topics.Keys);
            }
        }
    }

    /// <summary>Returns the latest known cursor for <paramref name="topic"/>, or <see langword="null"/>.</summary>
    public StreamCursor? GetCursor(string topic)
    {
        if (topic == null)
        {
            throw new ArgumentNullException(nameof(topic));
        }

        lock (_sync)
        {
            return _topics.TryGetValue(topic, out StreamCursor? cursor) ? cursor : null;
        }
    }

    /// <summary>
    /// Starts the background stream loop (if not running) and completes when a <c>connected</c> handshake arrives.
    /// Cancelling <paramref name="ct"/> before the handshake stops the loop and throws <see cref="OperationCanceledException"/>.
    /// </summary>
    public async Task ConnectAsync(CancellationToken ct = default)
    {
        ThrowIfDisposed();
        ct.ThrowIfCancellationRequested();

        Task waitTask;
        CancellationTokenSource? loopCts;
        lock (_sync)
        {
            if (_state == StreamConnectionState.Connected)
            {
                return;
            }

            if (_connectedWaiter == null || _connectedWaiter.Task.IsCompleted)
            {
                _connectedWaiter = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            }

            waitTask = _connectedWaiter.Task;
            if (_loopTask == null || _loopTask.IsCompleted)
            {
                _loopCts = CancellationTokenSource.CreateLinkedTokenSource(_lifetimeCts.Token);
                CancellationToken loopToken = _loopCts.Token;
                _loopTask = Task.Run(() => RunLoopAsync(loopToken));
            }

            loopCts = _loopCts;
        }

        if (ct.CanBeCanceled)
        {
            var cancelSignal = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            using (ct.Register(static state => ((TaskCompletionSource<bool>)state!).TrySetResult(true), cancelSignal))
            {
                Task completed = await Task.WhenAny(waitTask, cancelSignal.Task).ConfigureAwait(false);
                if (completed != waitTask)
                {
                    bool stop;
                    lock (_sync)
                    {
                        stop = _state != StreamConnectionState.Connected && ReferenceEquals(_loopCts, loopCts);
                    }

                    if (stop)
                    {
                        CancelQuietly(loopCts);
                    }

                    throw new OperationCanceledException(ct);
                }
            }
        }

        await waitTask.ConfigureAwait(false);
    }

    /// <summary>
    /// Subscribes the current session to <paramref name="topics"/> via <c>POST {prefix}/sessions/{connId}/subs</c>,
    /// sending the last known cursor per topic for gap replay.
    /// </summary>
    /// <exception cref="InvalidOperationException">The client is not connected.</exception>
    public async Task<IReadOnlyList<TopicSubscribeResult>> SubscribeAsync(IEnumerable<string> topics, CancellationToken ct = default)
    {
        ThrowIfDisposed();
        List<string> requested = NormalizeTopics(topics);
        if (requested.Count == 0)
        {
            return Array.Empty<TopicSubscribeResult>();
        }

        string connId = ConnId ?? throw new InvalidOperationException("SseStreamClient is not connected; call ConnectAsync first.");

        var items = new List<TopicSubscribeItem>(requested.Count);
        var added = new List<string>();
        lock (_sync)
        {
            foreach (string topic in requested)
            {
                if (_topics.TryGetValue(topic, out StreamCursor? cursor))
                {
                    items.Add(cursor.HasValue
                        ? new TopicSubscribeItem(topic, cursor.Value.Epoch, cursor.Value.Seq)
                        : new TopicSubscribeItem(topic));
                }
                else
                {
                    _topics[topic] = null;
                    added.Add(topic);
                    items.Add(new TopicSubscribeItem(topic));
                }
            }
        }

        SubscribeResponse response;
        try
        {
            string body = MinimalEnvelopeJson.SerializeSubscribeRequest(items, null);
            string json = await PostSubscriptionsAsync(connId, body, ct).ConfigureAwait(false);
            response = MinimalEnvelopeJson.ParseSubscribeResponse(json);
        }
        catch
        {
            lock (_sync)
            {
                foreach (string topic in added)
                {
                    if (_topics.TryGetValue(topic, out StreamCursor? cursor) && !cursor.HasValue)
                    {
                        _topics.Remove(topic);
                    }
                }
            }

            throw;
        }

        var requestedSet = new HashSet<string>(requested, StringComparer.Ordinal);
        var resync = new List<string>();
        lock (_sync)
        {
            foreach (TopicSubscribeResult result in response.Results)
            {
                if (!requestedSet.Contains(result.Topic))
                {
                    continue;
                }

                if (!result.Allowed)
                {
                    _topics.Remove(result.Topic);
                    continue;
                }

                if (!result.Replayed && result.Epoch.Length > 0 && result.Seq >= 0)
                {
                    _topics.TryGetValue(result.Topic, out StreamCursor? existing);
                    if (!existing.HasValue
                        || !string.Equals(existing.Value.Epoch, result.Epoch, StringComparison.Ordinal)
                        || result.Seq > existing.Value.Seq)
                    {
                        _topics[result.Topic] = new StreamCursor(result.Epoch, result.Seq);
                    }
                }
                else if (!_topics.ContainsKey(result.Topic))
                {
                    _topics[result.Topic] = null;
                }

                if (result.ResyncRequired)
                {
                    resync.Add(result.Topic);
                }
            }
        }

        foreach (string topic in resync)
        {
            SafeInvoke(OnResyncRequired, topic);
        }

        return response.Results;
    }

    /// <summary>
    /// Removes <paramref name="topics"/> from the local subscription table and, when connected, sends a <c>remove</c> request.
    /// </summary>
    public async Task UnsubscribeAsync(IEnumerable<string> topics, CancellationToken ct = default)
    {
        ThrowIfDisposed();
        List<string> requested = NormalizeTopics(topics);
        if (requested.Count == 0)
        {
            return;
        }

        string? connId;
        lock (_sync)
        {
            foreach (string topic in requested)
            {
                _topics.Remove(topic);
            }

            connId = _connId;
        }

        if (connId == null)
        {
            return;
        }

        string body = MinimalEnvelopeJson.SerializeSubscribeRequest(null, requested);
        await PostSubscriptionsAsync(connId, body, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Forces an immediate reconnect: interrupts an active reconnect backoff delay, aborts a pending connect attempt,
    /// and kills the live socket (via its watchdog) so the stream re-opens right away with every tracked
    /// <c>(epoch, seq)</c> cursor. A forced reconnect is not reported through <see cref="OnError"/>.
    /// No-op when the client is disposed or the stream loop is not running.
    /// </summary>
    public void TriggerReconnectNow()
    {
        if (Volatile.Read(ref _disposed) != 0)
        {
            return;
        }

        CancellationTokenSource? backoff;
        CancellationTokenSource? attempt;
        WatchdogState? watchdog;
        lock (_sync)
        {
            if (_loopTask == null || _loopTask.IsCompleted)
            {
                return;
            }

            // Set before cancelling so a loop that is just about to enter backoff skips the delay.
            Interlocked.Exchange(ref _reconnectNowRequested, 1);
            backoff = _backoffInterruptCts;
            _backoffInterruptCts = null;
            attempt = _attemptCts;
            watchdog = _activeWatchdog;
        }

        CancelQuietly(backoff);
        watchdog?.Kill();
        CancelQuietly(attempt);
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        if (_networkWatcher != null)
        {
            _networkWatcher.NetworkChanged -= OnNetworkChanged;
            _networkWatcher.Dispose();
        }

        TaskCompletionSource<bool>? waiter;
        lock (_sync)
        {
            _state = StreamConnectionState.Disposed;
            _connId = null;
            waiter = _connectedWaiter;
        }

        CancelQuietly(_lifetimeCts);
        waiter?.TrySetException(new ObjectDisposedException(nameof(SseStreamClient)));
        SafeInvoke(OnStateChanged, StreamConnectionState.Disposed);
        _http.Dispose();
    }

    /// <summary>
    /// Builds the SSE endpoint URI: <c>{base}{prefix}{streamPath}?topics=t1,t2&amp;cursors=c1,c2</c> where each topic is
    /// URL-encoded and each cursor is the URL-encoded text <c>topic|epoch|seq</c>.
    /// </summary>
    public static Uri BuildStreamUri(
        Uri baseUri,
        string? routePrefix,
        string? streamPath,
        IEnumerable<KeyValuePair<string, StreamCursor?>>? topics)
    {
        if (baseUri == null)
        {
            throw new ArgumentNullException(nameof(baseUri));
        }

        var sb = new StringBuilder(CombineUrl(baseUri, routePrefix, streamPath));
        if (topics != null)
        {
            var topicPart = new StringBuilder();
            var cursorPart = new StringBuilder();
            foreach (KeyValuePair<string, StreamCursor?> entry in topics)
            {
                if (string.IsNullOrEmpty(entry.Key))
                {
                    continue;
                }

                if (topicPart.Length > 0)
                {
                    topicPart.Append(',');
                }

                topicPart.Append(Uri.EscapeDataString(entry.Key));
                if (entry.Value.HasValue)
                {
                    if (cursorPart.Length > 0)
                    {
                        cursorPart.Append(',');
                    }

                    StreamCursor cursor = entry.Value.Value;
                    cursorPart.Append(Uri.EscapeDataString(
                        entry.Key + "|" + cursor.Epoch + "|" + cursor.Seq.ToString(CultureInfo.InvariantCulture)));
                }
            }

            if (topicPart.Length > 0)
            {
                sb.Append("?topics=").Append(topicPart);
                if (cursorPart.Length > 0)
                {
                    sb.Append("&cursors=").Append(cursorPart);
                }
            }
        }

        return new Uri(sb.ToString(), UriKind.Absolute);
    }

    /// <summary>
    /// Exponential backoff with equal jitter: <c>d = min(max, initial * 2^attempt)</c>, result in <c>[d/2, d]</c>.
    /// </summary>
    /// <param name="attempt">Zero-based reconnect attempt.</param>
    /// <param name="initialDelay">Delay for attempt 0 (before jitter).</param>
    /// <param name="maxDelay">Upper bound.</param>
    /// <param name="jitterSample">Random sample in <c>[0, 1]</c>.</param>
    public static TimeSpan ComputeReconnectDelay(int attempt, TimeSpan initialDelay, TimeSpan maxDelay, double jitterSample)
    {
        if (attempt < 0)
        {
            attempt = 0;
        }

        if (double.IsNaN(jitterSample) || jitterSample < 0)
        {
            jitterSample = 0;
        }
        else if (jitterSample > 1)
        {
            jitterSample = 1;
        }

        double initialMs = Math.Max(0, initialDelay.TotalMilliseconds);
        double maxMs = Math.Max(initialMs, maxDelay.TotalMilliseconds);
        double ceiling = Math.Min(maxMs, initialMs * Math.Pow(2, Math.Min(attempt, 30)));
        double half = ceiling / 2;
        return TimeSpan.FromMilliseconds(half + (half * jitterSample));
    }

    /// <summary>
    /// Reads <paramref name="stream"/> to completion, passing every chunk to <paramref name="onData"/>, while a watchdog
    /// tracks monotonic time (<see cref="Stopwatch.GetTimestamp"/>) since the last received byte. When
    /// <paramref name="timeout"/> elapses without data, or <paramref name="cancellationToken"/> is cancelled, the watchdog
    /// forcibly disposes <paramref name="resource"/> AND <paramref name="stream"/> to unblock a hung <c>ReadAsync</c>
    /// (on <c>net462</c> <c>NetworkStream.ReadAsync</c> ignores cancellation tokens).
    /// </summary>
    /// <returns>Total number of bytes read when the stream ends normally.</returns>
    /// <exception cref="TimeoutException">The watchdog fired.</exception>
    /// <exception cref="OperationCanceledException"><paramref name="cancellationToken"/> was cancelled.</exception>
    public static Task<long> ReadStreamWithWatchdogAsync(
        Stream stream,
        IDisposable resource,
        TimeSpan timeout,
        Action<byte[], int, int> onData,
        CancellationToken cancellationToken = default)
    {
        if (timeout <= TimeSpan.Zero && timeout != Timeout.InfiniteTimeSpan)
        {
            throw new ArgumentOutOfRangeException(nameof(timeout), "Timeout must be positive or Timeout.InfiniteTimeSpan.");
        }

        return ReadStreamCoreAsync(stream, resource, () => timeout, onData, cancellationToken);
    }

    internal static async Task<long> ReadStreamCoreAsync(
        Stream stream,
        IDisposable resource,
        Func<TimeSpan> timeoutProvider,
        Action<byte[], int, int> onData,
        CancellationToken cancellationToken,
        int bufferSize = 8192,
        Action<WatchdogState?>? watchdogTracker = null)
    {
        if (stream == null)
        {
            throw new ArgumentNullException(nameof(stream));
        }

        if (resource == null)
        {
            throw new ArgumentNullException(nameof(resource));
        }

        if (timeoutProvider == null)
        {
            throw new ArgumentNullException(nameof(timeoutProvider));
        }

        if (onData == null)
        {
            throw new ArgumentNullException(nameof(onData));
        }

        cancellationToken.ThrowIfCancellationRequested();

        var state = new WatchdogState(stream, resource);
        watchdogTracker?.Invoke(state);
        using var watchdogCts = new CancellationTokenSource();
        Task watchdog = Task.Run(() => RunWatchdogAsync(state, timeoutProvider, watchdogCts.Token));
        CancellationTokenRegistration registration = cancellationToken.Register(static s => ((WatchdogState)s!).Kill(), state);
        try
        {
            var buffer = new byte[bufferSize];
            long total = 0;
            while (true)
            {
                int read;
                try
                {
                    Task<int> readTask = stream.ReadAsync(buffer, 0, buffer.Length, cancellationToken);
                    if (!readTask.IsCompleted)
                    {
                        Task completed = await Task.WhenAny(readTask, state.KilledTask).ConfigureAwait(false);
                        if (completed == state.KilledTask)
                        {
                            if (state.TimedOut)
                            {
                                throw new TimeoutException("No data received within the watchdog timeout; the connection was closed.");
                            }

                            cancellationToken.ThrowIfCancellationRequested();
                            return total;
                        }
                    }

                    read = await readTask.ConfigureAwait(false);
                }
                catch (Exception ex) when (state.TimedOut)
                {
                    throw new TimeoutException("No data received within the watchdog timeout; the connection was closed.", ex);
                }
                catch (Exception ex) when (cancellationToken.IsCancellationRequested && ex is not OperationCanceledException)
                {
                    throw new OperationCanceledException("The read was cancelled.", ex, cancellationToken);
                }

                if (read <= 0)
                {
                    if (state.TimedOut)
                    {
                        throw new TimeoutException("No data received within the watchdog timeout; the connection was closed.");
                    }

                    cancellationToken.ThrowIfCancellationRequested();
                    return total;
                }

                state.Touch();
                total += read;
                onData(buffer, 0, read);
                state.Touch();
            }
        }
        finally
        {
            watchdogTracker?.Invoke(null);
            registration.Dispose();
            CancelQuietly(watchdogCts);
            try
            {
                await watchdog.ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                // Expected when the watchdog is stopped.
            }
        }
    }

    private static async Task RunWatchdogAsync(WatchdogState state, Func<TimeSpan> timeoutProvider, CancellationToken token)
    {
        while (!token.IsCancellationRequested)
        {
            TimeSpan timeout = timeoutProvider();
            TimeSpan wait;
            if (timeout <= TimeSpan.Zero)
            {
                // Infinite: re-evaluate periodically in case the provider changes.
                wait = TimeSpan.FromMilliseconds(500);
            }
            else
            {
                TimeSpan elapsed = state.Elapsed;
                if (elapsed >= timeout)
                {
                    state.TimedOut = true;
                    state.Kill();
                    return;
                }

                wait = timeout - elapsed;
                if (wait < TimeSpan.FromMilliseconds(1))
                {
                    wait = TimeSpan.FromMilliseconds(1);
                }
                else if (wait > TimeSpan.FromSeconds(1))
                {
                    // Cap so a shortened timeout (e.g. after the handshake) takes effect promptly.
                    wait = TimeSpan.FromSeconds(1);
                }
            }

            try
            {
                await Task.Delay(wait, token).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                return;
            }
        }
    }

    private async Task RunLoopAsync(CancellationToken token)
    {
        int attempt = 0;
        bool everConnected = false;
        Exception? lastError = null;
        try
        {
            while (!token.IsCancellationRequested)
            {
                SetState(everConnected || attempt > 0 ? StreamConnectionState.Reconnecting : StreamConnectionState.Connecting);
                var context = new ConnectionContext();
                Exception failure;
                // A reconnect request raised before this attempt is satisfied by the attempt itself. Clear the flag
                // BEFORE publishing the attempt CTS so a request that cancels this attempt is classified as forced.
                Interlocked.Exchange(ref _reconnectNowRequested, 0);
                var attemptCts = CancellationTokenSource.CreateLinkedTokenSource(token);
                lock (_sync)
                {
                    _attemptCts = attemptCts;
                }

                try
                {
                    await RunConnectionAsync(context, attemptCts.Token).ConfigureAwait(false);
                    failure = new IOException("The event stream was closed by the server.");
                }
                catch (OperationCanceledException) when (token.IsCancellationRequested)
                {
                    break;
                }
                catch (Exception ex)
                {
                    failure = ex;
                }
                finally
                {
                    lock (_sync)
                    {
                        if (ReferenceEquals(_attemptCts, attemptCts))
                        {
                            _attemptCts = null;
                        }
                    }

                    attemptCts.Dispose();
                }

                bool forced = Interlocked.Exchange(ref _reconnectNowRequested, 0) != 0;
                lastError = forced ? null : failure;

                if (context.HandshakeReceived)
                {
                    everConnected = true;
                    attempt = 0;
                }

                lock (_sync)
                {
                    _connId = null;
                }

                if (token.IsCancellationRequested)
                {
                    break;
                }

                if (forced)
                {
                    // Explicit TriggerReconnectNow: reconnect immediately, without error reporting or backoff.
                    continue;
                }

                SafeInvoke(OnError, failure);

                if (!everConnected && IsFatal(failure))
                {
                    FailWaiter(failure);
                    break;
                }

                if (!_options.AutoReconnect)
                {
                    FailWaiter(failure);
                    break;
                }

                double jitter;
                lock (_random)
                {
                    jitter = _random.NextDouble();
                }

                TimeSpan delay = ComputeReconnectDelay(attempt, _options.InitialReconnectDelay, _options.MaxReconnectDelay, jitter);
                if (attempt < int.MaxValue)
                {
                    attempt++;
                }

                SetState(StreamConnectionState.Reconnecting);
                if (!await WaitBackoffAsync(delay, token).ConfigureAwait(false))
                {
                    break;
                }
            }
        }
        catch (Exception ex)
        {
            // Defensive: never let the background loop fault unobserved.
            lastError = ex;
            SafeInvoke(OnError, ex);
        }
        finally
        {
            lock (_sync)
            {
                _connId = null;
            }

            if (token.IsCancellationRequested || lastError == null)
            {
                FailWaiter(null);
            }
            else
            {
                FailWaiter(lastError);
            }

            SetState(StreamConnectionState.Disconnected);
        }
    }

    /// <summary>Waits for the reconnect backoff; returns <see langword="false"/> when the loop must stop.</summary>
    private async Task<bool> WaitBackoffAsync(TimeSpan delay, CancellationToken token)
    {
        using (var interruptCts = CancellationTokenSource.CreateLinkedTokenSource(token))
        {
            lock (_sync)
            {
                _backoffInterruptCts = interruptCts;
            }

            try
            {
                // A TriggerReconnectNow that raced ahead of the swap above has already set the flag.
                if (Volatile.Read(ref _reconnectNowRequested) == 0)
                {
                    await Task.Delay(delay, interruptCts.Token).ConfigureAwait(false);
                }
            }
            catch (OperationCanceledException)
            {
                // Lifetime cancellation or TriggerReconnectNow; distinguished below.
            }
            finally
            {
                lock (_sync)
                {
                    if (ReferenceEquals(_backoffInterruptCts, interruptCts))
                    {
                        _backoffInterruptCts = null;
                    }
                }
            }
        }

        return !token.IsCancellationRequested;
    }

    private void OnNetworkChanged() => TriggerReconnectNow();

    private void TrackWatchdog(WatchdogState? state)
    {
        lock (_sync)
        {
            _activeWatchdog = state;
        }
    }

    private async Task RunConnectionAsync(ConnectionContext context, CancellationToken token)
    {
        Interlocked.Exchange(ref _watchdogTimeoutTicks, (_options.HeartbeatTimeout ?? StreamClientOptions.DefaultHeartbeatTimeout).Ticks);

        Uri uri;
        lock (_sync)
        {
            uri = BuildStreamUri(_options.BaseUri, _options.RoutePrefix, _options.StreamPath, _topics);
        }

        using var request = new HttpRequestMessage(HttpMethod.Get, uri);
        request.Headers.Accept.ParseAdd("text/event-stream");
        request.Headers.CacheControl = new CacheControlHeaderValue { NoCache = true };
        await ApplyAuthorizationAsync(request, token).ConfigureAwait(false);

        HttpResponseMessage response;
        using (var headersCts = CancellationTokenSource.CreateLinkedTokenSource(token))
        {
            // Keep a practical floor for initial TCP/TLS/header latency even when a short heartbeat watchdog is configured.
            long minHeaderTicks = TimeSpan.FromSeconds(5).Ticks;
            headersCts.CancelAfter(TimeSpan.FromTicks(Math.Max(CurrentWatchdogTimeout.Ticks, minHeaderTicks)));
            try
            {
                response = await _http.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, headersCts.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException ex) when (!token.IsCancellationRequested)
            {
                throw new TimeoutException("Timed out waiting for the event stream response headers.", ex);
            }
        }

        WatchdogState? watchdog = null;
        Stream? stream = null;
        try
        {
            if (!response.IsSuccessStatusCode)
            {
                throw new StreamFlowHttpException(
                    response.StatusCode,
                    "Event stream request failed with HTTP " + ((int)response.StatusCode).ToString(CultureInfo.InvariantCulture)
                    + " (" + response.ReasonPhrase + ").");
            }

            stream = await response.Content.ReadAsStreamAsync().ConfigureAwait(false);
            var parser = new SseLineParser(evt => HandleEvent(context, evt));
            await ReadStreamCoreAsync(
                    stream,
                    response,
                    () => TimeSpan.FromTicks(Interlocked.Read(ref _watchdogTimeoutTicks)),
                    parser.Feed,
                    token,
                    watchdogTracker: state =>
                    {
                        if (state != null)
                        {
                            watchdog = state;
                        }

                        TrackWatchdog(state);
                    })
                .ConfigureAwait(false);
        }
        finally
        {
            // A killed watchdog already disposes the response and stream off-thread. Disposing them again here could
            // block the loop: on net462, closing an unfinished chunked ConnectStream tries to drain the (silent) socket.
            if (watchdog == null || !watchdog.IsKilled)
            {
                stream?.Dispose();
                response.Dispose();
            }
        }
    }

    private void HandleEvent(ConnectionContext context, SseEvent evt)
    {
        switch (evt.EventType)
        {
            case StreamFrameConstants.ConnectedEvent:
                HandleHandshake(context, MinimalEnvelopeJson.ParseConnectedHandshake(evt.Data));
                return;
            case StreamFrameConstants.SignalEvent:
            case StreamFrameConstants.UpsertEvent:
            case StreamFrameConstants.PatchEvent:
            case StreamFrameConstants.DeleteEvent:
            case StreamFrameConstants.ResyncEvent:
            case SseLineParser.DefaultEventType:
                break;
            default:
                return;
        }

        StreamEnvelope envelope;
        try
        {
            envelope = MinimalEnvelopeJson.ParseEnvelope(evt.Data);
        }
        catch (FormatException ex)
        {
            SafeInvoke(OnError, new FormatException("Malformed '" + evt.EventType + "' envelope: " + ex.Message, ex));
            return;
        }

        if (envelope.Op == StreamOp.Heartbeat)
        {
            return;
        }

        lock (_sync)
        {
            if (envelope.Seq >= 0 && envelope.Epoch.Length > 0 && _topics.TryGetValue(envelope.Topic, out StreamCursor? current))
            {
                if (!current.HasValue
                    || !string.Equals(current.Value.Epoch, envelope.Epoch, StringComparison.Ordinal)
                    || envelope.Seq > current.Value.Seq)
                {
                    _topics[envelope.Topic] = new StreamCursor(envelope.Epoch, envelope.Seq);
                }
            }
        }

        SafeInvoke(OnEnvelope, envelope);
        if (envelope.Op == StreamOp.Resync)
        {
            SafeInvoke(OnResyncRequired, envelope.Topic);
        }
    }

    private void HandleHandshake(ConnectionContext context, ConnectedHandshake handshake)
    {
        TimeSpan timeout = _options.HeartbeatTimeout
            ?? (handshake.HeartbeatMs > 0
                ? Net462HttpHardening.ComputeWatchdogTimeout(TimeSpan.FromMilliseconds(handshake.HeartbeatMs))
                : StreamClientOptions.DefaultHeartbeatTimeout);
        Interlocked.Exchange(ref _watchdogTimeoutTicks, timeout.Ticks);

        TaskCompletionSource<bool>? waiter;
        lock (_sync)
        {
            _connId = handshake.ConnId;
            waiter = _connectedWaiter;
        }

        context.HandshakeReceived = true;
        SetState(StreamConnectionState.Connected);
        waiter?.TrySetResult(true);
    }

    private async Task<string> PostSubscriptionsAsync(string connId, string body, CancellationToken ct)
    {
        var uri = new Uri(CombineUrl(_options.BaseUri, _options.RoutePrefix, "sessions", Uri.EscapeDataString(connId), "subs"), UriKind.Absolute);
        using var request = new HttpRequestMessage(HttpMethod.Post, uri)
        {
            Content = new StringContent(body, Encoding.UTF8, JsonMediaType)
        };
        request.Headers.Accept.ParseAdd(JsonMediaType);
        await ApplyAuthorizationAsync(request, ct).ConfigureAwait(false);

        using HttpResponseMessage response = await _http.SendAsync(request, HttpCompletionOption.ResponseContentRead, ct).ConfigureAwait(false);
        string text = response.Content == null ? string.Empty : await response.Content.ReadAsStringAsync().ConfigureAwait(false);
        if (!response.IsSuccessStatusCode)
        {
            throw new StreamFlowHttpException(
                response.StatusCode,
                "Subscription request failed with HTTP " + ((int)response.StatusCode).ToString(CultureInfo.InvariantCulture)
                + " (" + response.ReasonPhrase + ").");
        }

        return text;
    }

    private async Task ApplyAuthorizationAsync(HttpRequestMessage request, CancellationToken ct)
    {
        Func<CancellationToken, Task<string?>>? provider = _options.AccessTokenProvider;
        if (provider == null)
        {
            return;
        }

        string? token = await provider(ct).ConfigureAwait(false);
        if (!string.IsNullOrEmpty(token))
        {
            request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", token);
        }
    }

    private void SetState(StreamConnectionState next)
    {
        lock (_sync)
        {
            if (_state == next || _state == StreamConnectionState.Disposed)
            {
                return;
            }

            _state = next;
        }

        SafeInvoke(OnStateChanged, next);
    }

    private void FailWaiter(Exception? error)
    {
        TaskCompletionSource<bool>? waiter;
        lock (_sync)
        {
            waiter = _connectedWaiter;
        }

        if (waiter == null || waiter.Task.IsCompleted)
        {
            return;
        }

        if (error == null)
        {
            if (Volatile.Read(ref _disposed) != 0)
            {
                waiter.TrySetException(new ObjectDisposedException(nameof(SseStreamClient)));
            }
            else
            {
                waiter.TrySetCanceled();
            }
        }
        else
        {
            waiter.TrySetException(error);
        }
    }

    private void SafeInvoke<T>(Action<T>? callback, T argument)
    {
        if (callback == null)
        {
            return;
        }

        try
        {
            callback(argument);
        }
        catch (Exception ex)
        {
            Action<Exception>? onError = OnError;
            if (onError == null || ReferenceEquals(callback, onError))
            {
                return;
            }

            try
            {
                onError(ex);
            }
            catch
            {
                // OnError itself failed; nothing more can be done without risking the reader thread.
            }
        }
    }

    private static bool IsFatal(Exception error)
    {
        if (error is StreamFlowHttpException http)
        {
            int code = (int)http.ResponseStatusCode;
            return code >= 400 && code < 500 && code != 408 && code != 429;
        }

        return false;
    }

    private static List<string> NormalizeTopics(IEnumerable<string> topics)
    {
        if (topics == null)
        {
            throw new ArgumentNullException(nameof(topics));
        }

        var seen = new HashSet<string>(StringComparer.Ordinal);
        var list = new List<string>();
        foreach (string topic in topics)
        {
            if (string.IsNullOrWhiteSpace(topic))
            {
                throw new ArgumentException("Topics must not be null or whitespace.", nameof(topics));
            }

            if (seen.Add(topic))
            {
                list.Add(topic);
            }
        }

        return list;
    }

    private static string CombineUrl(Uri baseUri, params string?[] segments)
    {
        var sb = new StringBuilder(baseUri.GetLeftPart(UriPartial.Path).TrimEnd('/'));
        foreach (string? segment in segments)
        {
            if (segment == null)
            {
                continue;
            }

            string trimmed = segment.Trim('/');
            if (trimmed.Length > 0)
            {
                sb.Append('/').Append(trimmed);
            }
        }

        return sb.ToString();
    }

    private static void CancelQuietly(CancellationTokenSource? cts)
    {
        if (cts == null)
        {
            return;
        }

        try
        {
            cts.Cancel();
        }
        catch (ObjectDisposedException)
        {
        }
        catch (AggregateException)
        {
            // A registered callback threw; cancellation still took effect.
        }
    }

    private void ThrowIfDisposed()
    {
        if (Volatile.Read(ref _disposed) != 0)
        {
            throw new ObjectDisposedException(nameof(SseStreamClient));
        }
    }

    private sealed class ConnectionContext
    {
        public bool HandshakeReceived;
    }

    internal sealed class WatchdogState
    {
        private readonly Stream _stream;
        private readonly IDisposable _resource;
        private readonly TaskCompletionSource<bool> _killedTcs = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        private long _lastActivity;
        private int _killed;
        private int _timedOut;

        public WatchdogState(Stream stream, IDisposable resource)
        {
            _stream = stream;
            _resource = resource;
            _lastActivity = Stopwatch.GetTimestamp();
        }

        public Task KilledTask => _killedTcs.Task;

        public bool IsKilled => Volatile.Read(ref _killed) != 0;

        public bool TimedOut
        {
            get => Volatile.Read(ref _timedOut) != 0;
            set => Volatile.Write(ref _timedOut, value ? 1 : 0);
        }

        public TimeSpan Elapsed
        {
            get
            {
                long delta = Stopwatch.GetTimestamp() - Interlocked.Read(ref _lastActivity);
                if (delta <= 0)
                {
                    return TimeSpan.Zero;
                }

                return TimeSpan.FromTicks((long)(delta * ((double)TimeSpan.TicksPerSecond / Stopwatch.Frequency)));
            }
        }

        public void Touch() => Interlocked.Exchange(ref _lastActivity, Stopwatch.GetTimestamp());

        /// <summary>Signals termination immediately and disposes response/stream off-thread so a draining socket cannot stall the watchdog.</summary>
        public void Kill()
        {
            if (Interlocked.Exchange(ref _killed, 1) != 0)
            {
                return;
            }

            _killedTcs.TrySetResult(true);

            _ = Task.Run(() =>
            {
                try
                {
                    _resource.Dispose();
                }
                catch (Exception)
                {
                    // Best-effort teardown.
                }

                try
                {
                    _stream.Dispose();
                }
                catch (Exception)
                {
                    // Best-effort teardown.
                }
            });
        }
    }
}
