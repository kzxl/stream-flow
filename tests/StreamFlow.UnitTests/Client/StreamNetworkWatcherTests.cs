using System;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.IO;
using System.Net;
using System.Net.Http;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using StreamFlow.Client;
using StreamFlow.UnitTests.Infrastructure;
using Xunit;

namespace StreamFlow.UnitTests.Client;

public sealed class StreamNetworkWatcherTests
{
    private const string Handshake = "event: connected\ndata: {\"connId\":\"c1\",\"heartbeatMs\":15000}\n\n";

    [Fact]
    public async Task Burst_IsCoalescedIntoSingleCallbackAfterDebounce()
    {
        using var watcher = new StreamNetworkWatcher(TimeSpan.FromMilliseconds(150), hookSystemEvents: false);
        int changed = 0;
        long lastSignalTicks = 0;
        long firedTicks = 0;
        watcher.NetworkChanged += () =>
        {
            Interlocked.Exchange(ref firedTicks, Stopwatch.GetTimestamp());
            Interlocked.Increment(ref changed);
        };

        for (int i = 0; i < 5; i++)
        {
            watcher.NotifyNetworkChanged();
            Interlocked.Exchange(ref lastSignalTicks, Stopwatch.GetTimestamp());
            await Task.Delay(30);
        }

        Assert.Equal(0, Volatile.Read(ref changed));
        await TestWait.UntilAsync(() => Volatile.Read(ref changed) > 0, "debounced NetworkChanged");
        await Task.Delay(400);

        Assert.Equal(1, Volatile.Read(ref changed));
        double sinceLastMs = (Interlocked.Read(ref firedTicks) - Interlocked.Read(ref lastSignalTicks)) * 1000.0 / Stopwatch.Frequency;
        Assert.True(sinceLastMs >= 100, "Fired before the debounce window elapsed after the last signal: " + sinceLastMs + " ms");
    }

    [Fact]
    public async Task Unavailable_RaisesAvailabilityChangedOnly()
    {
        using var watcher = new StreamNetworkWatcher(TimeSpan.FromMilliseconds(50), hookSystemEvents: false);
        var availability = new ConcurrentQueue<bool>();
        int changed = 0;
        watcher.AvailabilityChanged += availability.Enqueue;
        watcher.NetworkChanged += () => Interlocked.Increment(ref changed);

        watcher.NotifyNetworkChanged(isAvailable: true);
        watcher.NotifyNetworkChanged(isAvailable: false);
        await TestWait.UntilAsync(() => !availability.IsEmpty, "AvailabilityChanged");
        await Task.Delay(150);

        Assert.Equal(new[] { false }, availability.ToArray());
        Assert.Equal(0, Volatile.Read(ref changed));

        watcher.NotifyNetworkChanged(isAvailable: true);
        await TestWait.UntilAsync(() => Volatile.Read(ref changed) == 1, "NetworkChanged after availability restored");
        Assert.Equal(new[] { false, true }, availability.ToArray());
    }

    [Fact]
    public void Debounce_IsClampedToMinimumAndDefaults()
    {
        using var tiny = new StreamNetworkWatcher(TimeSpan.FromMilliseconds(1), hookSystemEvents: false);
        using var fallback = new StreamNetworkWatcher(null, hookSystemEvents: false);

        Assert.Equal(StreamNetworkWatcher.MinimumDebounce, tiny.Debounce);
        Assert.Equal(TimeSpan.FromMilliseconds(300), fallback.Debounce);
    }

    [Fact]
    public async Task Dispose_SuppressesPendingCallback_AndIsIdempotent()
    {
        var watcher = new StreamNetworkWatcher(TimeSpan.FromMilliseconds(50), hookSystemEvents: false);
        int changed = 0;
        watcher.NetworkChanged += () => Interlocked.Increment(ref changed);

        watcher.NotifyNetworkChanged();
        watcher.Dispose();
        watcher.Dispose();
        watcher.NotifyNetworkChanged();
        await Task.Delay(200);

        Assert.Equal(0, Volatile.Read(ref changed));
    }

    [Fact]
    public void SystemHookedWatcher_DisposesCleanly()
    {
        var watcher = new StreamNetworkWatcher();
        _ = watcher.IsNetworkAvailable;
        watcher.Dispose();
    }

    [Fact]
    public void Options_ValidateNetworkChangeDebounce()
    {
        Assert.True(new StreamClientOptions().ReconnectOnNetworkChange);
        Assert.Equal(TimeSpan.FromMilliseconds(300), new StreamClientOptions().NetworkChangeDebounce);
        Assert.Throws<ArgumentOutOfRangeException>(() => new SseStreamClient(new StreamClientOptions
        {
            BaseUri = new Uri("http://localhost/"),
            NetworkChangeDebounce = TimeSpan.Zero,
        }));

        using var disabled = new SseStreamClient(new StreamClientOptions
        {
            BaseUri = new Uri("http://localhost/"),
            ReconnectOnNetworkChange = false,
            NetworkChangeDebounce = TimeSpan.Zero,
        });
        Assert.Null(disabled.NetworkWatcher);
    }

    [Fact]
    public void TriggerReconnectNow_IsNoOpWhenNotStartedOrDisposed()
    {
        var handler = new ScriptedHandler(endFirstStream: true);
        var client = new SseStreamClient(Options(handler, reconnectOnNetworkChange: true));
        Assert.NotNull(client.NetworkWatcher);

        client.TriggerReconnectNow();
        client.Dispose();
        client.TriggerReconnectNow();

        Assert.Equal(0, handler.StreamRequests);
    }

    [Fact]
    public async Task TriggerReconnectNow_WakesReconnectBackoffImmediately()
    {
        var handler = new ScriptedHandler(endFirstStream: true);
        var errors = new ConcurrentQueue<Exception>();
        using var client = new SseStreamClient(Options(handler, reconnectOnNetworkChange: false));
        client.OnError = errors.Enqueue;

        await client.ConnectAsync();

        // The first stream ends right after the handshake -> the loop enters a 15-30 s reconnect backoff.
        await TestWait.UntilAsync(() => !errors.IsEmpty, "stream-closed error");
        await TestWait.UntilAsync(() => client.State == StreamConnectionState.Reconnecting, "Reconnecting state");
        await Task.Delay(100);
        Assert.Equal(1, handler.StreamRequests);

        var sw = Stopwatch.StartNew();
        client.TriggerReconnectNow();
        await TestWait.UntilAsync(() => handler.StreamRequests == 2, "reconnect after TriggerReconnectNow", TimeSpan.FromSeconds(5));
        await TestWait.UntilAsync(() => client.State == StreamConnectionState.Connected, "reconnected", TimeSpan.FromSeconds(5));

        Assert.True(sw.Elapsed < TimeSpan.FromSeconds(3), "Backoff was not interrupted: " + sw.Elapsed);
        Assert.Single(errors);
    }

    [Fact]
    public async Task TriggerReconnectNow_KillsLiveSocketAndReconnectsWithoutError()
    {
        var handler = new ScriptedHandler(endFirstStream: false);
        var errors = new ConcurrentQueue<Exception>();
        using var client = new SseStreamClient(Options(handler, reconnectOnNetworkChange: false));
        client.OnError = errors.Enqueue;

        await client.ConnectAsync();
        Assert.Equal(1, handler.StreamRequests);

        var sw = Stopwatch.StartNew();
        client.TriggerReconnectNow();
        await TestWait.UntilAsync(() => handler.StreamRequests == 2, "reconnect after kill", TimeSpan.FromSeconds(5));
        await TestWait.UntilAsync(() => client.State == StreamConnectionState.Connected, "reconnected", TimeSpan.FromSeconds(5));

        Assert.True(sw.Elapsed < TimeSpan.FromSeconds(3), "Reconnect was not immediate: " + sw.Elapsed);
        await TestWait.UntilAsync(() => handler.FirstStreamDisposed, "stale stream disposed", TimeSpan.FromSeconds(3));
        Assert.Empty(errors);
    }

    [Fact]
    public async Task NetworkChange_TriggersImmediateReconnect()
    {
        var handler = new ScriptedHandler(endFirstStream: false);
        var errors = new ConcurrentQueue<Exception>();
        using var client = new SseStreamClient(Options(handler, reconnectOnNetworkChange: true));
        client.OnError = errors.Enqueue;

        await client.ConnectAsync();
        Assert.Equal(1, handler.StreamRequests);

        client.NetworkWatcher!.NotifyNetworkChanged();
        client.NetworkWatcher.NotifyNetworkChanged();
        await TestWait.UntilAsync(() => handler.StreamRequests == 2, "reconnect after network change", TimeSpan.FromSeconds(5));
        await TestWait.UntilAsync(() => client.State == StreamConnectionState.Connected, "reconnected", TimeSpan.FromSeconds(5));
        await Task.Delay(200);

        Assert.Equal(2, handler.StreamRequests); // burst coalesced into one reconnect
        Assert.Empty(errors);
    }

    private static StreamClientOptions Options(HttpMessageHandler handler, bool reconnectOnNetworkChange) => new()
    {
        BaseUri = new Uri("http://streamflow.test/"),
        HttpMessageHandler = handler,
        InitialReconnectDelay = TimeSpan.FromSeconds(30),
        MaxReconnectDelay = TimeSpan.FromSeconds(30),
        ReconnectOnNetworkChange = reconnectOnNetworkChange,
        NetworkChangeDebounce = TimeSpan.FromMilliseconds(50),
    };

    /// <summary>Serves the SSE handshake; the first stream either ends (EOF) or hangs until disposed, later streams hang.</summary>
    private sealed class ScriptedHandler : HttpMessageHandler
    {
        private readonly bool _endFirstStream;
        private int _streamRequests;
        private ScriptedStream? _first;

        public ScriptedHandler(bool endFirstStream) => _endFirstStream = endFirstStream;

        public int StreamRequests => Volatile.Read(ref _streamRequests);

        public bool FirstStreamDisposed => Volatile.Read(ref _first)?.IsDisposed == true;

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            int n = Interlocked.Increment(ref _streamRequests);
            var stream = new ScriptedStream(Encoding.UTF8.GetBytes(Handshake), endAfterData: n == 1 && _endFirstStream);
            if (n == 1)
            {
                Volatile.Write(ref _first, stream);
            }

            return Task.FromResult(new HttpResponseMessage(HttpStatusCode.OK) { Content = new StreamContent(stream) });
        }
    }

    private sealed class ScriptedStream : Stream
    {
        private readonly byte[] _data;
        private readonly bool _endAfterData;
        private readonly TaskCompletionSource<int> _hang = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int _position;
        private int _disposed;

        public ScriptedStream(byte[] data, bool endAfterData)
        {
            _data = data;
            _endAfterData = endAfterData;
        }

        public bool IsDisposed => Volatile.Read(ref _disposed) != 0;

        public override bool CanRead => true;

        public override bool CanSeek => false;

        public override bool CanWrite => false;

        public override long Length => throw new NotSupportedException();

        public override long Position
        {
            get => throw new NotSupportedException();
            set => throw new NotSupportedException();
        }

        public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken)
        {
            if (_position < _data.Length)
            {
                int n = Math.Min(count, _data.Length - _position);
                Buffer.BlockCopy(_data, _position, buffer, offset, n);
                _position += n;
                return Task.FromResult(n);
            }

            return _endAfterData ? Task.FromResult(0) : _hang.Task;
        }

        public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            byte[] array = new byte[buffer.Length];
            return new ValueTask<int>(ReadAsync(array, 0, array.Length, cancellationToken).ContinueWith(
                t =>
                {
                    int n = t.Result;
                    array.AsSpan(0, n).CopyTo(buffer.Span);
                    return n;
                },
                CancellationToken.None,
                TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default));
        }

        public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();

        public override void Flush()
        {
        }

        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();

        public override void SetLength(long value) => throw new NotSupportedException();

        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();

        protected override void Dispose(bool disposing)
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 0)
            {
                _hang.TrySetResult(0);
            }

            base.Dispose(disposing);
        }
    }
}
