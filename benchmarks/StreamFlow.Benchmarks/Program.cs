using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Runtime;
using System.Runtime.InteropServices;
using System.Text;
using System.Text.Encodings.Web;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using StreamFlow.Abstractions;
using StreamFlow.Client;
using StreamFlow.Server;

namespace StreamFlow.Benchmarks;

/// <summary>
/// Dependency-free micro benchmarks for StreamFlow hot paths. Uses <see cref="Stopwatch"/>, a warmup pass,
/// <see cref="GC.GetTotalAllocatedBytes(bool)"/> and <see cref="GC.CollectionCount(int)"/>.
/// Run with: <c>dotnet run -c Release --project benchmarks/StreamFlow.Benchmarks</c>.
/// </summary>
internal static class Program
{
    private const string FanoutTopic = "orders";
    private const int FanoutEvents = 2_000;
    private const int FanoutDrainEvery = 100;
    private const int FanoutKeySpace = 500;

    private const int CoalescingUpdates = 10_000;
    private const int CoalescingKeys = 50;
    private const int CoalescingFlushEvery = 100;
    private const int CoalescingStaleEvery = 97;
    private const int CoalescingEchoEvery = 250;
    private const string LocalOrigin = "local-client-mutation";

    private const int RingCapacity = 1_024;
    private const int RingFill = 2_048;
    private const int ReplayLookups = 10_000;
    private const int ReplayMissedFrames = 50;
    private const string ReplayEpoch = "bench01";

    private static readonly int[] s_subscriberCounts = { 100, 500 };
    private static readonly DateTimeOffset s_timestamp = new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
    private static readonly string[] s_statuses = { "Open", "Picking", "Packed", "Shipped" };

    private static readonly JsonSerializerOptions s_naiveJson = new(JsonSerializerDefaults.Web)
    {
        Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping,
        WriteIndented = false
    };

    public static async Task<int> Main()
    {
        CultureInfo.DefaultThreadCurrentCulture = CultureInfo.InvariantCulture;
        CultureInfo.CurrentCulture = CultureInfo.InvariantCulture;

        var total = Stopwatch.StartNew();
        TextWriter output = Console.Out;

        output.WriteLine("# StreamFlow benchmarks");
        output.WriteLine();
        output.WriteLine($"- Runtime: {RuntimeInformation.FrameworkDescription} ({RuntimeInformation.ProcessArchitecture})");
        output.WriteLine($"- OS: {RuntimeInformation.OSDescription}");
        output.WriteLine($"- Logical CPUs: {Environment.ProcessorCount}, Server GC: {GCSettings.IsServerGC}");
#if DEBUG
        output.WriteLine("- WARNING: Debug build. Use `-c Release` for meaningful numbers.");
#endif
        output.WriteLine();

        await RunFanoutSuiteAsync(output).ConfigureAwait(false);
        RunCoalescingSuite(output);
        RunReplaySuite(output);

        output.WriteLine($"Total wall time: {total.Elapsed.TotalSeconds:F2} s");
        return 0;
    }

    // ---------------------------------------------------------------------------------------------
    // 1. Shared-byte SSE fanout vs naive per-subscriber JSON serialization
    // ---------------------------------------------------------------------------------------------

    private static async Task RunFanoutSuiteAsync(TextWriter output)
    {
        FanoutInput input = FanoutInput.Create(FanoutEvents);

        // Warmup: JIT both paths and prime thread-static serializer buffers.
        await RunBrokerFanoutAsync(10, 200, input).ConfigureAwait(false);
        RunNaiveFanout(10, 200, input);

        var table = new MarkdownTable(
            "Scenario", "Subs", "Events", "Frames", "Elapsed ms", "Events/s", "Frames/s",
            "Alloc MB", "Alloc B/frame", "Avg frame B", "Gen0", "Gen1", "Gen2");
        var comparison = new MarkdownTable("Subs", "Speedup (naive ms / shared ms)", "Allocation reduction (naive B / shared B)");

        foreach (int subscribers in s_subscriberCounts)
        {
            FanoutResult shared = await RunBrokerFanoutAsync(subscribers, FanoutEvents, input).ConfigureAwait(false);
            FanoutResult naive = RunNaiveFanout(subscribers, FanoutEvents, input);

            AddFanoutRow(table, "StreamBroker shared-byte", subscribers, shared);
            AddFanoutRow(table, "Naive per-subscriber JSON", subscribers, naive);
            comparison.AddRow(
                Format.Int(subscribers),
                Format.Ratio(naive.Sample.Elapsed.TotalMilliseconds, shared.Sample.Elapsed.TotalMilliseconds),
                Format.Ratio(naive.Sample.AllocatedBytes, shared.Sample.AllocatedBytes));
        }

        output.WriteLine($"## 1. SSE fanout: 1 publisher -> N subscribers, {Format.Int(FanoutEvents)} events");
        output.WriteLine();
        output.WriteLine($"Shared-byte path publishes through `StreamBroker` and drains every session queue every {FanoutDrainEvery} events.");
        output.WriteLine("Naive path runs `JsonSerializer.SerializeToUtf8Bytes` + SSE framing once per subscriber per event.");
        output.WriteLine();
        table.Write(output);
        output.WriteLine();
        comparison.Write(output);
        output.WriteLine();
    }

    private static void AddFanoutRow(MarkdownTable table, string scenario, int subscribers, FanoutResult result)
    {
        Sample s = result.Sample;
        double seconds = s.Elapsed.TotalSeconds;
        table.AddRow(
            scenario,
            Format.Int(subscribers),
            Format.Int(result.Events),
            Format.Int(result.Frames),
            Format.Ms(s.Elapsed),
            Format.Rate(result.Events, seconds),
            Format.Rate(result.Frames, seconds),
            Format.Megabytes(s.AllocatedBytes),
            Format.Fixed1(result.Frames == 0 ? 0 : (double)s.AllocatedBytes / result.Frames),
            Format.Fixed1(result.Frames == 0 ? 0 : (double)result.WireBytes / result.Frames),
            Format.Int(s.Gen0),
            Format.Int(s.Gen1),
            Format.Int(s.Gen2));
    }

    private static async Task<FanoutResult> RunBrokerFanoutAsync(int subscribers, int events, FanoutInput input)
    {
        var options = new StreamFlowServerOptions
        {
            RingBufferCapacity = RingCapacity,
            SessionQueueCapacity = FanoutDrainEvery * 2
        };
        var metrics = new StreamFlowMetrics();
        var broker = new StreamBroker(options, new SseFrameSerializer(), new DefaultTopicAuthorizer(options), metrics);
        var auth = new StreamAuthContext("bench-user", isAuthenticated: true);
        TopicSubscribeItem[] subscription = { new TopicSubscribeItem(FanoutTopic) };

        var sessions = new StreamSession[subscribers];
        for (int i = 0; i < subscribers; i++)
        {
            StreamSession session = broker.CreateSession(auth);
            (SubscribeStatus status, _) = await broker
                .SubscribeSessionAsync(session.ConnId, auth, subscription, CancellationToken.None)
                .ConfigureAwait(false);
            if (status != SubscribeStatus.Ok)
            {
                throw new InvalidOperationException($"Subscription failed with status {status}.");
            }

            sessions[i] = session;
        }

        long frames = 0;
        long wireBytes = 0;
        var measurement = Measurement.Start();
        for (int i = 0; i < events; i++)
        {
            await broker.PublishAsync(input.Requests[i]).ConfigureAwait(false);
            if ((i + 1) % FanoutDrainEvery == 0 || i == events - 1)
            {
                DrainResult drained = Drain(sessions);
                frames += drained.Frames;
                wireBytes += drained.Bytes;
            }
        }

        Sample sample = measurement.Stop();

        foreach (StreamSession session in sessions)
        {
            broker.RemoveSession(session.ConnId);
        }

        long expected = (long)events * subscribers;
        if (frames != expected || metrics.SlowConsumerDrops != 0)
        {
            throw new InvalidOperationException(
                $"Fanout verification failed: frames={frames}, expected={expected}, drops={metrics.SlowConsumerDrops}.");
        }

        return new FanoutResult(events, frames, wireBytes, sample);
    }

    private static DrainResult Drain(StreamSession[] sessions)
    {
        long frames = 0;
        long bytes = 0;
        foreach (StreamSession session in sessions)
        {
            while (session.Reader.TryRead(out SerializedStreamFrame? frame))
            {
                frames++;
                bytes += frame.SseBytes.Length;
            }
        }

        return new DrainResult(frames, bytes);
    }

    private static FanoutResult RunNaiveFanout(int subscribers, int events, FanoutInput input)
    {
        long frames = 0;
        long wireBytes = 0;
        var measurement = Measurement.Start();
        for (int i = 0; i < events; i++)
        {
            StreamPublishRequest request = input.Requests[i];
            long seq = i + 1;
            var envelope = new NaiveEnvelope(
                request.Topic,
                ReplayEpoch,
                seq,
                StreamFrameConstants.UpsertEvent,
                request.Key,
                request.Version,
                s_timestamp,
                input.Payloads[i]);

            for (int s = 0; s < subscribers; s++)
            {
                byte[] json = JsonSerializer.SerializeToUtf8Bytes(envelope, s_naiveJson);
                byte[] frame = FormatNaiveFrame(envelope.Epoch, seq, envelope.Op, json);
                frames++;
                wireBytes += frame.Length;
            }
        }

        Sample sample = measurement.Stop();
        return new FanoutResult(events, frames, wireBytes, sample);
    }

    private static byte[] FormatNaiveFrame(string epoch, long seq, string eventName, byte[] json)
    {
        string header = "id: " + epoch + ":" + seq.ToString(CultureInfo.InvariantCulture) + "\nevent: " + eventName + "\ndata: ";
        byte[] headerBytes = Encoding.UTF8.GetBytes(header);
        var frame = new byte[headerBytes.Length + json.Length + 2];
        Buffer.BlockCopy(headerBytes, 0, frame, 0, headerBytes.Length);
        Buffer.BlockCopy(json, 0, frame, headerBytes.Length, json.Length);
        frame[frame.Length - 2] = (byte)'\n';
        frame[frame.Length - 1] = (byte)'\n';
        return frame;
    }

    // ---------------------------------------------------------------------------------------------
    // 2. UI coalescing redraw reduction
    // ---------------------------------------------------------------------------------------------

    private static void RunCoalescingSuite(TextWriter output)
    {
        StreamEnvelope[] updates = BuildCoalescingUpdates(CoalescingUpdates, CoalescingKeys);

        // Warmup.
        RunCoalescingCase(updates, CoalescingFlushEvery);

        var table = new MarkdownTable(
            "Flush mode", "Received", "Batches (redraws)", "Rows applied", "Compacted", "Stale drops", "Echo drops",
            "Redraw reduction", "Row reduction", "Elapsed ms", "Updates/s", "Alloc KB", "Gen0");

        AddCoalescingRow(table, $"Every {CoalescingFlushEvery} updates", RunCoalescingCase(updates, CoalescingFlushEvery));
        AddCoalescingRow(table, "Single burst", RunCoalescingCase(updates, CoalescingUpdates));

        output.WriteLine($"## 2. UI coalescing: {Format.Int(CoalescingUpdates)} updates across {CoalescingKeys} keys");
        output.WriteLine();
        output.WriteLine("`StreamCoalescingBuffer` with `AutoStartTimer = false` and explicit `FlushNow()`.");
        output.WriteLine($"Every {CoalescingStaleEvery}th update carries a stale `ver`; every {CoalescingEchoEvery}th update echoes a local `origin`.");
        output.WriteLine("Baseline: one UI redraw and one row write per received update.");
        output.WriteLine();
        table.Write(output);
        output.WriteLine();
    }

    private static StreamEnvelope[] BuildCoalescingUpdates(int count, int keys)
    {
        var result = new StreamEnvelope[count];
        for (int i = 0; i < count; i++)
        {
            int key = i % keys;
            long version = (i / keys) + 1;
            if ((i + 1) % CoalescingStaleEvery == 0 && version > 1)
            {
                // Re-delivers the previous version of this key: must be dropped by the monotonic `ver` guard.
                version--;
            }

            string? origin = (i + 1) % CoalescingEchoEvery == 0 ? LocalOrigin : null;
            string payload = "{\"id\":" + key.ToString(CultureInfo.InvariantCulture)
                + ",\"qty\":" + (i % 17).ToString(CultureInfo.InvariantCulture) + "}";
            result[i] = new StreamEnvelope(
                "grid.orders",
                ReplayEpoch,
                i + 1,
                StreamOp.Upsert,
                "row-" + key.ToString(CultureInfo.InvariantCulture),
                version,
                origin,
                s_timestamp,
                payload);
        }

        return result;
    }

    private static CoalescingResult RunCoalescingCase(StreamEnvelope[] updates, int flushEvery)
    {
        using var buffer = new StreamCoalescingBuffer(new StreamCoalescingOptions { AutoStartTimer = false });
        buffer.RecordLocalMutation(LocalOrigin);

        long rowsApplied = 0;
        buffer.OnBatch += batch => rowsApplied += batch.Upserts.Count + batch.Patches.Count + batch.Deletes.Count;

        var measurement = Measurement.Start();
        for (int i = 0; i < updates.Length; i++)
        {
            buffer.Enqueue(updates[i]);
            if ((i + 1) % flushEvery == 0)
            {
                buffer.FlushNow();
            }
        }

        buffer.FlushNow();
        Sample sample = measurement.Stop();

        return new CoalescingResult(
            buffer.ReceivedCount,
            buffer.FlushedBatchCount,
            rowsApplied,
            buffer.CoalescedCount,
            buffer.StaleDroppedCount,
            buffer.EchoSuppressedCount,
            sample);
    }

    private static void AddCoalescingRow(MarkdownTable table, string mode, CoalescingResult r)
    {
        table.AddRow(
            mode,
            Format.Int(r.Received),
            Format.Int(r.Batches),
            Format.Int(r.RowsApplied),
            Format.Int(r.Compacted),
            Format.Int(r.StaleDrops),
            Format.Int(r.EchoDrops),
            Format.Percent(1.0 - ((double)r.Batches / r.Received)),
            Format.Percent(1.0 - ((double)r.RowsApplied / r.Received)),
            Format.Ms(r.Sample.Elapsed),
            Format.Rate(r.Received, r.Sample.Elapsed.TotalSeconds),
            Format.Fixed1(r.Sample.AllocatedBytes / 1024.0),
            Format.Int(r.Sample.Gen0));
    }

    // ---------------------------------------------------------------------------------------------
    // 3. TopicRingBuffer replay throughput
    // ---------------------------------------------------------------------------------------------

    private static void RunReplaySuite(TextWriter output)
    {
        const string topic = "bench.replay";
        var serializer = new SseFrameSerializer();
        var ring = new TopicRingBuffer(topic, RingCapacity, ReplayEpoch);
        FanoutInput input = FanoutInput.Create(RingFill);
        for (int i = 0; i < RingFill; i++)
        {
            StreamPublishRequest source = input.Requests[i];
            ring.Append(
                new StreamPublishRequest(topic, source.Op, source.Key, source.Version, source.Origin, source.PayloadJson, source.TimestampUtc),
                serializer);
        }

        long head = ring.Seq;

        // Warmup.
        RunReplayCase(ring, head - ReplayMissedFrames, 1_000, ReplayStatus.Replayed);
        RunReplayCase(ring, head - RingCapacity - 1, 1_000, ReplayStatus.RequireResync);

        var table = new MarkdownTable(
            "Scenario", "Lookups", "Frames/lookup", "Elapsed ms", "Replays/s", "Frames/s", "Alloc B/replay", "Gen0");

        AddReplayRow(table, $"Replay {ReplayMissedFrames} missed frames",
            RunReplayCase(ring, head - ReplayMissedFrames, ReplayLookups, ReplayStatus.Replayed));
        AddReplayRow(table, $"Replay {RingCapacity} missed frames (full ring)",
            RunReplayCase(ring, head - RingCapacity, ReplayLookups, ReplayStatus.Replayed));
        AddReplayRow(table, "Evicted gap -> RequireResync",
            RunReplayCase(ring, head - RingCapacity - 1, ReplayLookups, ReplayStatus.RequireResync));

        output.WriteLine($"## 3. TopicRingBuffer replay: {Format.Int(RingCapacity)}-slot ring, {Format.Int(ReplayLookups)} lookups");
        output.WriteLine();
        output.WriteLine($"Ring filled with {Format.Int(RingFill)} frames (wrapped once); each lookup calls `TryReplay(epoch, seq)`.");
        output.WriteLine();
        table.Write(output);
        output.WriteLine();
    }

    private static ReplayRunResult RunReplayCase(TopicRingBuffer ring, long clientSeq, int lookups, ReplayStatus expected)
    {
        long frames = 0;
        var measurement = Measurement.Start();
        for (int i = 0; i < lookups; i++)
        {
            ReplayResult result = ring.TryReplay(ReplayEpoch, clientSeq);
            if (result.Status != expected)
            {
                throw new InvalidOperationException($"Replay returned {result.Status}, expected {expected}.");
            }

            frames += result.Frames.Length;
        }

        Sample sample = measurement.Stop();
        return new ReplayRunResult(lookups, frames, sample);
    }

    private static void AddReplayRow(MarkdownTable table, string scenario, ReplayRunResult r)
    {
        double seconds = r.Sample.Elapsed.TotalSeconds;
        table.AddRow(
            scenario,
            Format.Int(r.Lookups),
            Format.Int(r.Frames / r.Lookups),
            Format.Ms(r.Sample.Elapsed),
            Format.Rate(r.Lookups, seconds),
            Format.Rate(r.Frames, seconds),
            Format.Fixed1((double)r.Sample.AllocatedBytes / r.Lookups),
            Format.Int(r.Sample.Gen0));
    }

    // ---------------------------------------------------------------------------------------------
    // Infrastructure
    // ---------------------------------------------------------------------------------------------

    private sealed class FanoutInput
    {
        private FanoutInput(StreamPublishRequest[] requests, OrderPayload[] payloads)
        {
            Requests = requests;
            Payloads = payloads;
        }

        public StreamPublishRequest[] Requests { get; }

        public OrderPayload[] Payloads { get; }

        public static FanoutInput Create(int count)
        {
            var requests = new StreamPublishRequest[count];
            var payloads = new OrderPayload[count];
            for (int i = 0; i < count; i++)
            {
                int id = i % FanoutKeySpace;
                var payload = new OrderPayload(
                    id,
                    "Customer " + id.ToString(CultureInfo.InvariantCulture),
                    (i % 25) + 1,
                    12.5m + (i % 100),
                    s_statuses[i % s_statuses.Length]);
                payloads[i] = payload;
                requests[i] = new StreamPublishRequest(
                    FanoutTopic,
                    StreamOp.Upsert,
                    key: "order-" + id.ToString(CultureInfo.InvariantCulture),
                    version: i + 1,
                    origin: null,
                    payloadJson: JsonSerializer.Serialize(payload, s_naiveJson),
                    timestampUtc: s_timestamp);
            }

            return new FanoutInput(requests, payloads);
        }
    }

    private sealed record OrderPayload(int Id, string Customer, int Qty, decimal Price, string Status);

    private sealed record NaiveEnvelope(
        string Topic,
        string Epoch,
        long Seq,
        string Op,
        string? Key,
        long Ver,
        DateTimeOffset Ts,
        OrderPayload Payload);

    private readonly record struct DrainResult(long Frames, long Bytes);

    private sealed record FanoutResult(long Events, long Frames, long WireBytes, Sample Sample);

    private sealed record CoalescingResult(
        long Received,
        long Batches,
        long RowsApplied,
        long Compacted,
        long StaleDrops,
        long EchoDrops,
        Sample Sample);

    private sealed record ReplayRunResult(long Lookups, long Frames, Sample Sample);

    private sealed record Sample(TimeSpan Elapsed, long AllocatedBytes, int Gen0, int Gen1, int Gen2);

    private readonly struct Measurement
    {
        private readonly long _startTimestamp;
        private readonly long _startAllocated;
        private readonly int _startGen0;
        private readonly int _startGen1;
        private readonly int _startGen2;

        private Measurement(long startTimestamp, long startAllocated, int gen0, int gen1, int gen2)
        {
            _startTimestamp = startTimestamp;
            _startAllocated = startAllocated;
            _startGen0 = gen0;
            _startGen1 = gen1;
            _startGen2 = gen2;
        }

        public static Measurement Start()
        {
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();
            return new Measurement(
                Stopwatch.GetTimestamp(),
                GC.GetTotalAllocatedBytes(precise: true),
                GC.CollectionCount(0),
                GC.CollectionCount(1),
                GC.CollectionCount(2));
        }

        public Sample Stop()
        {
            TimeSpan elapsed = Stopwatch.GetElapsedTime(_startTimestamp);
            long allocated = GC.GetTotalAllocatedBytes(precise: true) - _startAllocated;
            return new Sample(
                elapsed,
                allocated,
                GC.CollectionCount(0) - _startGen0,
                GC.CollectionCount(1) - _startGen1,
                GC.CollectionCount(2) - _startGen2);
        }
    }

    private static class Format
    {
        public static string Int(long value) => value.ToString("N0", CultureInfo.InvariantCulture);

        public static string Fixed1(double value) => value.ToString("N1", CultureInfo.InvariantCulture);

        public static string Ms(TimeSpan elapsed) => elapsed.TotalMilliseconds.ToString("N2", CultureInfo.InvariantCulture);

        public static string Megabytes(long bytes) => (bytes / (1024.0 * 1024.0)).ToString("N2", CultureInfo.InvariantCulture);

        public static string Percent(double fraction) => (fraction * 100.0).ToString("N2", CultureInfo.InvariantCulture) + " %";

        public static string Rate(long count, double seconds) =>
            seconds <= 0 ? "n/a" : (count / seconds).ToString("N0", CultureInfo.InvariantCulture);

        public static string Ratio(double numerator, double denominator) =>
            denominator <= 0 ? "n/a" : (numerator / denominator).ToString("N2", CultureInfo.InvariantCulture) + "x";
    }

    /// <summary>Renders a column-aligned GitHub-flavored Markdown table (first column left-aligned, others right-aligned).</summary>
    private sealed class MarkdownTable
    {
        private readonly string[] _headers;
        private readonly List<string[]> _rows = new();

        public MarkdownTable(params string[] headers) => _headers = headers;

        public void AddRow(params string[] cells)
        {
            if (cells.Length != _headers.Length)
            {
                throw new ArgumentException($"Expected {_headers.Length} cells, got {cells.Length}.", nameof(cells));
            }

            _rows.Add(cells);
        }

        public void Write(TextWriter output)
        {
            var widths = new int[_headers.Length];
            for (int c = 0; c < _headers.Length; c++)
            {
                widths[c] = Math.Max(3, _headers[c].Length);
                foreach (string[] row in _rows)
                {
                    widths[c] = Math.Max(widths[c], row[c].Length);
                }
            }

            WriteLine(output, _headers, widths);

            var separator = new StringBuilder("|");
            for (int c = 0; c < widths.Length; c++)
            {
                separator.Append(c == 0
                    ? " " + new string('-', widths[c]) + " |"
                    : " " + new string('-', widths[c] - 1) + ": |");
            }

            output.WriteLine(separator.ToString());

            foreach (string[] row in _rows)
            {
                WriteLine(output, row, widths);
            }
        }

        private static void WriteLine(TextWriter output, string[] cells, int[] widths)
        {
            var line = new StringBuilder("|");
            for (int c = 0; c < cells.Length; c++)
            {
                line.Append(' ')
                    .Append(c == 0 ? cells[c].PadRight(widths[c]) : cells[c].PadLeft(widths[c]))
                    .Append(" |");
            }

            output.WriteLine(line.ToString());
        }
    }
}
