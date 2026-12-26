using System;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using StreamFlow.Client;
using Xunit;

namespace StreamFlow.Net462Tests;

/// <summary>
/// Proves the watchdog unblocks a read that ignores its <see cref="CancellationToken"/> (the real <c>net462</c>
/// <c>NetworkStream.ReadAsync</c> behaviour) by disposing the stream and the owning resource.
/// </summary>
public sealed class WatchdogTests
{
    private static readonly TimeSpan Prompt = TimeSpan.FromSeconds(5);

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task HungRead_WatchdogDisposesStreamAndResource_ThrowsTimeout(bool throwOnDispose)
    {
        var stream = new HangingStream(throwOnDispose);
        var resource = new TrackingDisposable();
        var sw = Stopwatch.StartNew();

        await Assert.ThrowsAsync<TimeoutException>(() =>
            SseStreamClient.ReadStreamWithWatchdogAsync(stream, resource, TimeSpan.FromMilliseconds(150), (b, o, c) => { }));

        sw.Stop();
        Assert.True(stream.IsDisposed);
        Assert.True(resource.IsDisposed);
        Assert.True(stream.ReadStarted);
        Assert.True(stream.TokenIgnored);
        Assert.True(sw.Elapsed >= TimeSpan.FromMilliseconds(100), "Watchdog fired too early: " + sw.Elapsed);
        Assert.True(sw.Elapsed < Prompt, "Watchdog did not unblock the read promptly: " + sw.Elapsed);
    }

    [Fact]
    public async Task HungRead_CancellationDisposesStream_ThrowsOperationCanceled()
    {
        var stream = new HangingStream(throwOnDispose: true);
        var resource = new TrackingDisposable();
        using (var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(100)))
        {
            var sw = Stopwatch.StartNew();

            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                SseStreamClient.ReadStreamWithWatchdogAsync(stream, resource, Timeout.InfiniteTimeSpan, (b, o, c) => { }, cts.Token));

            Assert.True(sw.Elapsed < Prompt);
        }

        Assert.True(stream.IsDisposed);
        Assert.True(resource.IsDisposed);
    }

    [Fact]
    public async Task NormalStream_ReadsToEndWithoutTimeout()
    {
        byte[] payload = Encoding.UTF8.GetBytes(":ping\n\nid: e:1\ndata: x\n\n");
        var received = new MemoryStream();
        var resource = new TrackingDisposable();

        long total = await SseStreamClient.ReadStreamWithWatchdogAsync(
            new MemoryStream(payload), resource, TimeSpan.FromSeconds(5), (b, o, c) => received.Write(b, o, c));

        Assert.Equal(payload.Length, total);
        Assert.Equal(payload, received.ToArray());
        Assert.False(resource.IsDisposed);
    }

    [Fact]
    public async Task TricklingData_KeepsWatchdogAlive()
    {
        var stream = new TrickleStream(chunks: 6, delay: TimeSpan.FromMilliseconds(30));
        var resource = new TrackingDisposable();

        long total = await SseStreamClient.ReadStreamWithWatchdogAsync(stream, resource, TimeSpan.FromSeconds(2), (b, o, c) => { });

        Assert.Equal(6, total);
        Assert.False(resource.IsDisposed);
    }

    /// <summary>
    /// End-to-end over a REAL loopback socket with the default .NET Framework handler (HttpWebRequest / ConnectStream):
    /// the server sends a valid chunked SSE handshake and then goes silent without closing the TCP connection.
    /// </summary>
    [Fact]
    public async Task RealLoopbackSocket_SilentAfterHandshake_WatchdogFiresAndTearsDown()
    {
        IWebProxy originalProxy = WebRequest.DefaultWebProxy;
        WebRequest.DefaultWebProxy = null; // avoid WPAD auto-detection latency on the first request
        var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        TcpClient? serverSide = null;
        try
        {
            int port = ((IPEndPoint)listener.LocalEndpoint).Port;
            var timeoutSeen = new TaskCompletionSource<Exception>(TaskCreationOptions.RunContinuationsAsynchronously);
            var options = new StreamClientOptions
            {
                BaseUri = new Uri("http://127.0.0.1:" + port.ToString(CultureInfo.InvariantCulture) + "/"),
                HeartbeatTimeout = TimeSpan.FromMilliseconds(250),
                AutoReconnect = false,
                ReconnectOnNetworkChange = false,
            };

            var states = new System.Collections.Concurrent.ConcurrentQueue<StreamConnectionState>();
            using (var client = new SseStreamClient(options))
            {
                client.OnStateChanged = states.Enqueue;
                client.OnError = ex =>
                {
                    if (ex is TimeoutException)
                    {
                        timeoutSeen.TrySetResult(ex);
                    }
                };

                Task<TcpClient> acceptTask = listener.AcceptTcpClientAsync();
                Task connectTask = client.ConnectAsync();
                serverSide = await WithTimeout(acceptTask, TimeSpan.FromSeconds(10), "accept");
                NetworkStream network = serverSide.GetStream();

                string request = await ReadRequestHeadersAsync(network, TimeSpan.FromSeconds(10));
                Assert.StartsWith("GET /rt/stream", request, StringComparison.Ordinal);
                Assert.Contains("text/event-stream", request);

                const string handshake = "event: connected\ndata: {\"connId\":\"loop-1\",\"heartbeatMs\":100}\n\n";
                byte[] chunkBody = Encoding.UTF8.GetBytes(handshake);
                string head = "HTTP/1.1 200 OK\r\n"
                    + "Content-Type: text/event-stream\r\n"
                    + "Cache-Control: no-cache\r\n"
                    + "Transfer-Encoding: chunked\r\n"
                    + "\r\n"
                    + chunkBody.Length.ToString("X", CultureInfo.InvariantCulture) + "\r\n";
                byte[] headBytes = Encoding.ASCII.GetBytes(head);
                byte[] crlf = Encoding.ASCII.GetBytes("\r\n");
                await network.WriteAsync(headBytes, 0, headBytes.Length);
                await network.WriteAsync(chunkBody, 0, chunkBody.Length);
                await network.WriteAsync(crlf, 0, crlf.Length);
                await network.FlushAsync();

                // Handshake received over the real socket.
                await WithTimeout(connectTask, TimeSpan.FromSeconds(10), "connected handshake");
                var sw = Stopwatch.StartNew();
                Assert.Contains(StreamConnectionState.Connected, states);
                Assert.Equal(TimeSpan.FromMilliseconds(250), client.CurrentWatchdogTimeout);

                // The socket stays open and silent: the watchdog must unblock the hung ConnectStream read.
                Exception error = await WithTimeout(timeoutSeen.Task, TimeSpan.FromSeconds(3), "watchdog TimeoutException");
                Assert.IsType<TimeoutException>(error);

                // Clean teardown (AutoReconnect disabled): the loop ends and reports Disconnected promptly.
                while (client.State != StreamConnectionState.Disconnected)
                {
                    Assert.True(sw.Elapsed < TimeSpan.FromSeconds(3), "Client did not tear down within 3 s; state=" + client.State);
                    await Task.Delay(10);
                }

                Assert.Null(client.ConnId);
                Assert.True(sw.Elapsed < TimeSpan.FromSeconds(3), "Teardown took " + sw.Elapsed);
            }
        }
        finally
        {
            serverSide?.Close();
            listener.Stop();
            WebRequest.DefaultWebProxy = originalProxy;
        }
    }

    [Fact]
    public async Task InvalidTimeout_IsRejected()
    {
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
            SseStreamClient.ReadStreamWithWatchdogAsync(new MemoryStream(), new TrackingDisposable(), TimeSpan.Zero, (b, o, c) => { }));
    }

    private static async Task<T> WithTimeout<T>(Task<T> task, TimeSpan timeout, string what)
    {
        await WithTimeout((Task)task, timeout, what);
        return await task;
    }

    private static async Task WithTimeout(Task task, TimeSpan timeout, string what)
    {
        Task completed = await Task.WhenAny(task, Task.Delay(timeout));
        if (completed != task)
        {
            throw new TimeoutException("Timed out waiting for " + what + " after " + timeout + ".");
        }

        await task;
    }

    private static async Task<string> ReadRequestHeadersAsync(NetworkStream network, TimeSpan timeout)
    {
        var buffer = new byte[4096];
        var received = new StringBuilder();
        var sw = Stopwatch.StartNew();
        while (received.ToString().IndexOf("\r\n\r\n", StringComparison.Ordinal) < 0)
        {
            TimeSpan remaining = timeout - sw.Elapsed;
            if (remaining <= TimeSpan.Zero)
            {
                throw new TimeoutException("Request headers not received. Got: " + received);
            }

            int read = await WithTimeout(network.ReadAsync(buffer, 0, buffer.Length), remaining, "request headers");
            if (read <= 0)
            {
                throw new EndOfStreamException("Client closed before sending headers. Got: " + received);
            }

            received.Append(Encoding.ASCII.GetString(buffer, 0, read));
        }

        return received.ToString();
    }

    private sealed class TrackingDisposable : IDisposable
    {
        private int _disposed;

        public bool IsDisposed => Volatile.Read(ref _disposed) != 0;

        public void Dispose() => Interlocked.Exchange(ref _disposed, 1);
    }

    /// <summary>A stream whose ReadAsync ignores the token and completes only when the stream is disposed.</summary>
    private sealed class HangingStream : Stream
    {
        private readonly TaskCompletionSource<int> _pending = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly bool _throwOnDispose;
        private int _disposed;

        public HangingStream(bool throwOnDispose) => _throwOnDispose = throwOnDispose;

        public bool IsDisposed => Volatile.Read(ref _disposed) != 0;

        public bool ReadStarted { get; private set; }

        public bool TokenIgnored { get; private set; }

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
            ReadStarted = true;
            TokenIgnored = true; // deliberately never observes cancellationToken
            return _pending.Task;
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
                if (_throwOnDispose)
                {
                    _pending.TrySetException(new ObjectDisposedException(nameof(HangingStream)));
                }
                else
                {
                    _pending.TrySetResult(0);
                }
            }

            base.Dispose(disposing);
        }
    }

    /// <summary>Returns one byte per read after a short delay, then end-of-stream.</summary>
    private sealed class TrickleStream : Stream
    {
        private readonly TimeSpan _delay;
        private int _remaining;

        public TrickleStream(int chunks, TimeSpan delay)
        {
            _remaining = chunks;
            _delay = delay;
        }

        public override bool CanRead => true;

        public override bool CanSeek => false;

        public override bool CanWrite => false;

        public override long Length => throw new NotSupportedException();

        public override long Position
        {
            get => throw new NotSupportedException();
            set => throw new NotSupportedException();
        }

        public override async Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken)
        {
            if (_remaining == 0)
            {
                return 0;
            }

            await Task.Delay(_delay, cancellationToken);
            _remaining--;
            buffer[offset] = (byte)'x';
            return 1;
        }

        public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();

        public override void Flush()
        {
        }

        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();

        public override void SetLength(long value) => throw new NotSupportedException();

        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
    }
}
