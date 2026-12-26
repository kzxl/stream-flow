using System;
using System.Diagnostics;
using System.IO;
using System.Runtime.ExceptionServices;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using StreamFlow.Abstractions;
using StreamFlow.Server;

namespace StreamFlow.UnitTests.Infrastructure;

/// <summary>Manually advanced <see cref="TimeProvider"/> for deterministic expiry tests.</summary>
internal sealed class ManualTimeProvider : TimeProvider
{
    private DateTimeOffset _now;

    public ManualTimeProvider(DateTimeOffset start) => _now = start;

    public override DateTimeOffset GetUtcNow() => _now;

    public void Advance(TimeSpan delta) => _now += delta;
}

/// <summary>Manually advanced clock compatible with <c>StreamCoalescingOptions.Clock</c>.</summary>
internal sealed class ManualClock
{
    public ManualClock(DateTimeOffset start) => Now = start;

    public DateTimeOffset Now { get; private set; }

    public DateTimeOffset Read() => Now;

    public void Advance(TimeSpan delta) => Now += delta;
}

/// <summary>Serializer decorator that counts how many frames were serialized.</summary>
internal sealed class CountingSerializer : IStreamSerializer
{
    private readonly SseFrameSerializer _inner = new();
    private int _calls;

    public int Calls => Volatile.Read(ref _calls);

    public string ContentType => _inner.ContentType;

    public byte[] SerializeSseFrame(StreamEnvelope envelope)
    {
        Interlocked.Increment(ref _calls);
        return _inner.SerializeSseFrame(envelope);
    }

    public StreamEnvelope DeserializeEnvelope(string json) => _inner.DeserializeEnvelope(json);
}

internal static class TestWait
{
    public static readonly TimeSpan Default = TimeSpan.FromSeconds(10);

    /// <summary>Polls <paramref name="condition"/> until true or the timeout elapses (then fails).</summary>
    public static async Task UntilAsync(Func<bool> condition, string description, TimeSpan? timeout = null)
    {
        var sw = Stopwatch.StartNew();
        TimeSpan limit = timeout ?? Default;
        while (!condition())
        {
            if (sw.Elapsed > limit)
            {
                throw new TimeoutException("Timed out waiting for: " + description);
            }

            await Task.Delay(10);
        }
    }

    /// <summary>Reads from <paramref name="stream"/> until the accumulated UTF-8 text contains <paramref name="marker"/>.</summary>
    public static async Task<string> ReadUntilAsync(Stream stream, string marker, TimeSpan? timeout = null)
    {
        using var cts = new CancellationTokenSource(timeout ?? Default);
        var buffer = new byte[4096];
        var text = new StringBuilder();
        var bytes = new MemoryStream();
        while (!text.ToString().Contains(marker, StringComparison.Ordinal))
        {
            int read = await stream.ReadAsync(buffer.AsMemory(), cts.Token);
            if (read == 0)
            {
                throw new EndOfStreamException("Stream ended before marker '" + marker + "'. Received: " + text);
            }

            bytes.Write(buffer, 0, read);
            text.Clear().Append(Encoding.UTF8.GetString(bytes.ToArray()));
        }

        return text.ToString();
    }
}

/// <summary>Runs code on a dedicated STA thread (WinForms/WPF) and rethrows failures on the caller.</summary>
internal static class StaThread
{
    public static void Run(Action action, int timeoutMs = 15000)
    {
        Exception? error = null;
        var thread = new Thread(() =>
        {
            try
            {
                action();
            }
            catch (Exception ex)
            {
                error = ex;
            }
        });
        thread.SetApartmentState(ApartmentState.STA);
        thread.IsBackground = true;
        thread.Start();
        if (!thread.Join(timeoutMs))
        {
            throw new TimeoutException("STA test body did not finish in time.");
        }

        if (error is not null)
        {
            ExceptionDispatchInfo.Capture(error).Throw();
        }
    }
}

internal static class Envelopes
{
    public static readonly DateTimeOffset FixedTs = new(2026, 1, 2, 3, 4, 5, TimeSpan.Zero);

    public static StreamEnvelope Create(
        StreamOp op,
        string? key = "k1",
        long version = 1,
        string topic = "orders",
        string? origin = null,
        string? payload = null,
        long seq = 1,
        string epoch = "ep1") =>
        new(topic, epoch, seq, op, key, version, origin, FixedTs, payload);
}
