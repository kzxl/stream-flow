using System;
using System.Diagnostics;
using System.IO;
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

    [Fact]
    public async Task InvalidTimeout_IsRejected()
    {
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
            SseStreamClient.ReadStreamWithWatchdogAsync(new MemoryStream(), new TrackingDisposable(), TimeSpan.Zero, (b, o, c) => { }));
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
