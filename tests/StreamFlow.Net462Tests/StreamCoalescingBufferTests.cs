using System;
using System.Linq;
using StreamFlow.Abstractions;
using StreamFlow.Client;
using Xunit;

namespace StreamFlow.Net462Tests;

public sealed class StreamCoalescingBufferTests
{
    private static readonly DateTimeOffset T0 = new DateTimeOffset(2026, 3, 1, 8, 0, 0, TimeSpan.Zero);

    private DateTimeOffset _now = T0;

    [Fact]
    public void Burst_HundredUpdatesForFiveKeys_CoalesceToFive()
    {
        using (StreamCoalescingBuffer buffer = Create())
        {
            for (int i = 0; i < 100; i++)
            {
                Assert.True(buffer.Enqueue(Env(StreamOp.Upsert, "k" + (i % 5), (i / 5) + 1)));
            }

            CoalescedBatch batch = buffer.FlushNow();

            Assert.Equal(5, batch.Upserts.Count);
            Assert.All(batch.Upserts, e => Assert.Equal(20, e.Version));
            Assert.Equal(95, buffer.CoalescedCount);
        }
    }

    [Fact]
    public void MonotonicGuard_DropsOlderAndEqual()
    {
        using (StreamCoalescingBuffer buffer = Create())
        {
            Assert.True(buffer.Enqueue(Env(StreamOp.Upsert, "k", 5)));
            Assert.False(buffer.Enqueue(Env(StreamOp.Upsert, "k", 5)));
            Assert.False(buffer.Enqueue(Env(StreamOp.Patch, "k", 4)));
            Assert.Equal(2, buffer.StaleDroppedCount);
        }
    }

    [Fact]
    public void Tombstone_TtlBlocksLateUpserts_ThenExpires()
    {
        using (StreamCoalescingBuffer buffer = Create(TimeSpan.FromSeconds(45), TimeSpan.FromSeconds(60)))
        {
            Assert.True(buffer.Enqueue(Env(StreamOp.Delete, "k", 10)));
            buffer.FlushNow();

            _now = T0.AddSeconds(30);
            Assert.False(buffer.Enqueue(Env(StreamOp.Upsert, "k", 10)));
            Assert.False(buffer.Enqueue(Env(StreamOp.Upsert, "k", 9)));
            Assert.False(buffer.Enqueue(Env(StreamOp.Upsert, "k", 0)));

            _now = T0.AddSeconds(46);
            Assert.True(buffer.Enqueue(Env(StreamOp.Upsert, "k", 0)));

            Assert.True(buffer.Enqueue(Env(StreamOp.Upsert, "k", 11)));
            Assert.Equal(11, buffer.FlushNow().Upserts.Single().Version);
        }
    }

    [Fact]
    public void Tombstone_StrictlyHigherVersionAllowedImmediately()
    {
        using (StreamCoalescingBuffer buffer = Create())
        {
            buffer.Enqueue(Env(StreamOp.Delete, "k", 10));
            Assert.True(buffer.Enqueue(Env(StreamOp.Upsert, "k", 11)));
        }
    }

    [Fact]
    public void EqualVersionDelete_OverridesUpsert()
    {
        using (StreamCoalescingBuffer buffer = Create())
        {
            buffer.Enqueue(Env(StreamOp.Upsert, "k", 5));
            Assert.True(buffer.Enqueue(Env(StreamOp.Delete, "k", 5)));

            CoalescedBatch batch = buffer.FlushNow();
            Assert.Empty(batch.Upserts);
            Assert.Single(batch.Deletes);
        }
    }

    [Fact]
    public void EchoSuppression_WithTtlExpiry()
    {
        using (StreamCoalescingBuffer buffer = Create(TimeSpan.FromSeconds(45), TimeSpan.FromSeconds(60)))
        {
            buffer.RecordLocalMutation("m1");

            _now = T0.AddSeconds(59);
            Assert.False(buffer.Enqueue(Env(StreamOp.Upsert, "k", 1, "m1")));
            Assert.Equal(1, buffer.EchoSuppressedCount);

            _now = T0.AddSeconds(61);
            Assert.True(buffer.Enqueue(Env(StreamOp.Upsert, "k", 2, "m1")));
        }
    }

    [Fact]
    public void SignalsAndResync_AreBatched()
    {
        using (StreamCoalescingBuffer buffer = Create())
        {
            buffer.Enqueue(Env(StreamOp.Signal, null, 0));
            buffer.Enqueue(Env(StreamOp.Signal, null, 0));
            buffer.Enqueue(Env(StreamOp.Resync, null, 0));
            buffer.Enqueue(Env(StreamOp.Resync, null, 0));

            CoalescedBatch batch = buffer.FlushNow();
            Assert.Equal(2, batch.Signals.Count);
            Assert.Equal(new[] { "orders" }, batch.ResyncTopics.ToArray());
            Assert.Same(CoalescedBatch.Empty, buffer.FlushNow());
        }
    }

    private StreamCoalescingBuffer Create(TimeSpan? tombstoneTtl = null, TimeSpan? echoTtl = null)
    {
        var options = new StreamCoalescingOptions
        {
            AutoStartTimer = false,
            Clock = () => _now,
        };
        if (tombstoneTtl.HasValue)
        {
            options.TombstoneTtl = tombstoneTtl.Value;
        }

        if (echoTtl.HasValue)
        {
            options.EchoSuppressionTtl = echoTtl.Value;
        }

        return new StreamCoalescingBuffer(options);
    }

    private static StreamEnvelope Env(StreamOp op, string? key, long version, string? origin = null) =>
        new StreamEnvelope("orders", "ep", 1, op, key, version, origin, T0, null);
}
