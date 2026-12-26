using System;
using System.Collections.Generic;
using System.Linq;
using StreamFlow.Abstractions;
using StreamFlow.Client;
using StreamFlow.UnitTests.Infrastructure;
using Xunit;

namespace StreamFlow.UnitTests.Client;

public sealed class StreamCoalescingBufferTests
{
    private static readonly DateTimeOffset T0 = new(2026, 3, 1, 8, 0, 0, TimeSpan.Zero);

    private readonly ManualClock _clock = new(T0);

    [Fact]
    public void Burst_HundredUpdatesForFiveKeys_CoalesceToFiveLatest()
    {
        using StreamCoalescingBuffer buffer = Create();

        for (int i = 0; i < 100; i++)
        {
            Assert.True(buffer.Enqueue(Envelopes.Create(StreamOp.Upsert, key: "k" + (i % 5), version: (i / 5) + 1)));
        }

        Assert.Equal(5, buffer.PendingKeyCount);
        CoalescedBatch batch = buffer.FlushNow();

        Assert.Equal(5, batch.Upserts.Count);
        Assert.All(batch.Upserts, e => Assert.Equal(20, e.Version));
        Assert.Equal(new[] { "k0", "k1", "k2", "k3", "k4" }, batch.Upserts.Select(e => e.Key).OrderBy(k => k, StringComparer.Ordinal).ToArray());
        Assert.Equal(100, buffer.ReceivedCount);
        Assert.Equal(95, buffer.CoalescedCount);
        Assert.Equal(0, buffer.StaleDroppedCount);
        Assert.Equal(1, buffer.FlushedBatchCount);
        Assert.Equal(0, buffer.PendingKeyCount);
    }

    [Fact]
    public void SameKeyDifferentTopics_AreNotCoalesced()
    {
        using StreamCoalescingBuffer buffer = Create();

        buffer.Enqueue(Envelopes.Create(StreamOp.Upsert, key: "k", version: 1, topic: "a"));
        buffer.Enqueue(Envelopes.Create(StreamOp.Upsert, key: "k", version: 1, topic: "b"));

        Assert.Equal(2, buffer.FlushNow().Upserts.Count);
        Assert.Equal(0, buffer.CoalescedCount);
    }

    [Fact]
    public void MonotonicVersionGuard_DropsOlderAndEqualVersions()
    {
        using StreamCoalescingBuffer buffer = Create();

        Assert.True(buffer.Enqueue(Envelopes.Create(StreamOp.Upsert, version: 5, payload: "{\"v\":5}")));
        Assert.False(buffer.Enqueue(Envelopes.Create(StreamOp.Upsert, version: 5, payload: "{\"v\":\"dup\"}")));
        Assert.False(buffer.Enqueue(Envelopes.Create(StreamOp.Patch, version: 4)));
        Assert.True(buffer.Enqueue(Envelopes.Create(StreamOp.Patch, version: 6)));

        CoalescedBatch batch = buffer.FlushNow();

        Assert.Empty(batch.Upserts);
        StreamEnvelope latest = Assert.Single(batch.Patches);
        Assert.Equal(6, latest.Version);
        Assert.Equal(2, buffer.StaleDroppedCount);

        // The guard survives flushes.
        Assert.False(buffer.Enqueue(Envelopes.Create(StreamOp.Upsert, version: 6)));
        Assert.True(buffer.FlushNow().IsEmpty);
    }

    [Fact]
    public void UnversionedUpdates_AlwaysAccepted()
    {
        using StreamCoalescingBuffer buffer = Create();

        Assert.True(buffer.Enqueue(Envelopes.Create(StreamOp.Upsert, version: 0)));
        Assert.True(buffer.Enqueue(Envelopes.Create(StreamOp.Upsert, version: 0)));

        Assert.Single(buffer.FlushNow().Upserts);
        Assert.Equal(1, buffer.CoalescedCount);
    }

    [Fact]
    public void Tombstone_BlocksLateLowerOrEqualUpsertDuringTtl_AllowsStrictlyHigherImmediately()
    {
        using StreamCoalescingBuffer buffer = Create(o => o.TombstoneTtl = TimeSpan.FromSeconds(45));

        Assert.True(buffer.Enqueue(Envelopes.Create(StreamOp.Delete, version: 10)));
        buffer.FlushNow();

        _clock.Advance(TimeSpan.FromSeconds(10));
        Assert.False(buffer.Enqueue(Envelopes.Create(StreamOp.Upsert, version: 10)));
        Assert.False(buffer.Enqueue(Envelopes.Create(StreamOp.Upsert, version: 9)));
        Assert.False(buffer.Enqueue(Envelopes.Create(StreamOp.Patch, version: 3)));
        Assert.False(buffer.Enqueue(Envelopes.Create(StreamOp.Upsert, version: 0)));
        Assert.Equal(4, buffer.StaleDroppedCount);
        Assert.True(buffer.FlushNow().IsEmpty);

        Assert.True(buffer.Enqueue(Envelopes.Create(StreamOp.Upsert, version: 11)));
        Assert.Equal(11, Assert.Single(buffer.FlushNow().Upserts).Version);
    }

    [Fact]
    public void Tombstone_ExpiresAfterTtl_LateUnversionedUpsertAllowed()
    {
        using StreamCoalescingBuffer buffer = Create(o => o.TombstoneTtl = TimeSpan.FromSeconds(45));

        buffer.Enqueue(Envelopes.Create(StreamOp.Delete, version: 10));
        buffer.FlushNow();

        _clock.Advance(TimeSpan.FromSeconds(44));
        Assert.False(buffer.Enqueue(Envelopes.Create(StreamOp.Upsert, version: 0)));

        _clock.Advance(TimeSpan.FromSeconds(2));
        Assert.True(buffer.Enqueue(Envelopes.Create(StreamOp.Upsert, version: 0)));
        Assert.Single(buffer.FlushNow().Upserts);
    }

    [Theory]
    [InlineData(10)]
    [InlineData(9)]
    [InlineData(1)]
    public void Tombstone_ExpiryRemovesVersionEntry_LowerOrEqualVersionCanRecreate(long recreateVersion)
    {
        // Parity with the TS coalescer: an expired tombstone purges the key's version entry.
        using StreamCoalescingBuffer buffer = Create(o => o.TombstoneTtl = TimeSpan.FromSeconds(45));

        Assert.True(buffer.Enqueue(Envelopes.Create(StreamOp.Delete, version: 10)));
        buffer.FlushNow();
        Assert.Equal(1, buffer.TrackedKeyCount);

        _clock.Advance(TimeSpan.FromSeconds(30));
        Assert.False(buffer.Enqueue(Envelopes.Create(StreamOp.Upsert, version: recreateVersion)));

        _clock.Advance(TimeSpan.FromSeconds(16));
        Assert.True(buffer.Enqueue(Envelopes.Create(StreamOp.Upsert, version: recreateVersion)));
        Assert.Equal(recreateVersion, Assert.Single(buffer.FlushNow().Upserts).Version);
        Assert.Equal(1, buffer.TrackedKeyCount);
    }

    [Fact]
    public void Tombstone_ExpiryDuringPrune_RemovesVersionEntry()
    {
        using StreamCoalescingBuffer buffer = Create(o => o.TombstoneTtl = TimeSpan.FromSeconds(5));

        buffer.Enqueue(Envelopes.Create(StreamOp.Delete, key: "gone", version: 10));
        buffer.FlushNow();
        Assert.Equal(1, buffer.TrackedKeyCount);

        _clock.Advance(TimeSpan.FromSeconds(6));
        Assert.True(buffer.FlushNow().IsEmpty); // PruneIfDue runs here.
        Assert.Equal(0, buffer.TrackedKeyCount);

        Assert.True(buffer.Enqueue(Envelopes.Create(StreamOp.Upsert, key: "gone", version: 3)));
    }

    [Fact]
    public void Tombstone_RecreatedByHigherVersion_KeepsVersionGuardAfterTtl()
    {
        using StreamCoalescingBuffer buffer = Create(o => o.TombstoneTtl = TimeSpan.FromSeconds(5));

        buffer.Enqueue(Envelopes.Create(StreamOp.Delete, version: 10));
        Assert.True(buffer.Enqueue(Envelopes.Create(StreamOp.Upsert, version: 12)));
        buffer.FlushNow();

        _clock.Advance(TimeSpan.FromSeconds(10));
        buffer.FlushNow();
        Assert.False(buffer.Enqueue(Envelopes.Create(StreamOp.Upsert, version: 11)));
        Assert.True(buffer.Enqueue(Envelopes.Create(StreamOp.Upsert, version: 13)));
    }

    [Fact]
    public void MaxTrackedKeys_EvictsLeastRecentlyUsed_RetainsRecentlyRefreshed()
    {
        using StreamCoalescingBuffer buffer = Create(o => o.MaxTrackedKeys = 2);

        Assert.True(buffer.Enqueue(Envelopes.Create(StreamOp.Upsert, key: "a", version: 5)));
        Assert.True(buffer.Enqueue(Envelopes.Create(StreamOp.Upsert, key: "b", version: 5)));
        Assert.True(buffer.Enqueue(Envelopes.Create(StreamOp.Upsert, key: "a", version: 6))); // refresh "a"
        Assert.True(buffer.Enqueue(Envelopes.Create(StreamOp.Upsert, key: "c", version: 5))); // evicts "b"
        Assert.Equal(2, buffer.TrackedKeyCount);
        buffer.FlushNow();

        Assert.False(buffer.Enqueue(Envelopes.Create(StreamOp.Upsert, key: "a", version: 6)));
        Assert.False(buffer.Enqueue(Envelopes.Create(StreamOp.Upsert, key: "c", version: 5)));
        Assert.Equal(2, buffer.StaleDroppedCount);

        // "b" was evicted, so an older version is no longer recognised as stale.
        Assert.True(buffer.Enqueue(Envelopes.Create(StreamOp.Upsert, key: "b", version: 1)));
        Assert.Equal(2, buffer.TrackedKeyCount);
    }

    [Fact]
    public void MaxTrackedKeys_ReadAccessRefreshesRecency()
    {
        using StreamCoalescingBuffer buffer = Create(o => o.MaxTrackedKeys = 2);

        buffer.Enqueue(Envelopes.Create(StreamOp.Upsert, key: "a", version: 5));
        buffer.Enqueue(Envelopes.Create(StreamOp.Upsert, key: "b", version: 5));
        Assert.False(buffer.Enqueue(Envelopes.Create(StreamOp.Upsert, key: "a", version: 4))); // stale read touches "a"
        buffer.Enqueue(Envelopes.Create(StreamOp.Upsert, key: "c", version: 5)); // evicts "b", not "a"

        Assert.False(buffer.Enqueue(Envelopes.Create(StreamOp.Upsert, key: "a", version: 5)));
        Assert.True(buffer.Enqueue(Envelopes.Create(StreamOp.Upsert, key: "b", version: 1)));
    }

    [Fact]
    public void MaxTrackedKeys_BurstOverManyKeys_StaysBounded()
    {
        using StreamCoalescingBuffer buffer = Create(o => o.MaxTrackedKeys = 100);

        for (int i = 0; i < 1_000; i++)
        {
            buffer.Enqueue(Envelopes.Create(StreamOp.Upsert, key: "k" + i, version: 1));
        }

        Assert.Equal(100, buffer.TrackedKeyCount);
    }

    [Fact]
    public void Tombstone_DoesNotAffectOtherKeys()
    {
        using StreamCoalescingBuffer buffer = Create();

        buffer.Enqueue(Envelopes.Create(StreamOp.Delete, key: "gone", version: 10));

        Assert.True(buffer.Enqueue(Envelopes.Create(StreamOp.Upsert, key: "other", version: 1)));
    }

    [Theory]
    [InlineData(StreamOp.Upsert)]
    [InlineData(StreamOp.Patch)]
    public void EqualVersionDelete_OverridesPendingUpsertOrPatch(StreamOp op)
    {
        using StreamCoalescingBuffer buffer = Create();

        Assert.True(buffer.Enqueue(Envelopes.Create(op, version: 5)));
        Assert.True(buffer.Enqueue(Envelopes.Create(StreamOp.Delete, version: 5)));

        CoalescedBatch batch = buffer.FlushNow();

        Assert.Empty(batch.Upserts);
        Assert.Empty(batch.Patches);
        Assert.Equal(5, Assert.Single(batch.Deletes).Version);
        Assert.Equal(1, buffer.CoalescedCount);

        Assert.False(buffer.Enqueue(Envelopes.Create(StreamOp.Delete, version: 4)));
    }

    [Fact]
    public void EchoSuppression_DropsLocalOriginUntilTtlExpires()
    {
        using StreamCoalescingBuffer buffer = Create(o => o.EchoSuppressionTtl = TimeSpan.FromSeconds(60));
        buffer.RecordLocalMutation("mutation-1");

        _clock.Advance(TimeSpan.FromSeconds(30));
        Assert.False(buffer.Enqueue(Envelopes.Create(StreamOp.Upsert, version: 1, origin: "mutation-1")));
        Assert.True(buffer.Enqueue(Envelopes.Create(StreamOp.Upsert, key: "k2", version: 1, origin: "someone-else")));
        Assert.True(buffer.Enqueue(Envelopes.Create(StreamOp.Upsert, key: "k3", version: 1, origin: null)));
        Assert.Equal(1, buffer.EchoSuppressedCount);

        _clock.Advance(TimeSpan.FromSeconds(31));
        Assert.True(buffer.Enqueue(Envelopes.Create(StreamOp.Upsert, version: 2, origin: "mutation-1")));
        Assert.Equal(1, buffer.EchoSuppressedCount);
        Assert.Equal(3, buffer.FlushNow().Upserts.Count);
    }

    [Fact]
    public void EchoSuppression_CanBeDisabled()
    {
        using StreamCoalescingBuffer buffer = Create(o => o.SuppressSelfEcho = false);
        buffer.RecordLocalMutation("m");

        Assert.True(buffer.Enqueue(Envelopes.Create(StreamOp.Upsert, origin: "m")));
        Assert.Throws<ArgumentException>(() => buffer.RecordLocalMutation(""));
    }

    [Fact]
    public void SignalsAndResync_AreBatchedInOrder()
    {
        using StreamCoalescingBuffer buffer = Create();

        Assert.True(buffer.Enqueue(Envelopes.Create(StreamOp.Signal, key: null, version: 0, seq: 1)));
        Assert.True(buffer.Enqueue(Envelopes.Create(StreamOp.Resync, key: null, topic: "b")));
        Assert.True(buffer.Enqueue(Envelopes.Create(StreamOp.Signal, key: null, version: 0, seq: 2)));
        Assert.True(buffer.Enqueue(Envelopes.Create(StreamOp.Resync, key: null, topic: "a")));
        Assert.True(buffer.Enqueue(Envelopes.Create(StreamOp.Resync, key: null, topic: "b")));
        Assert.False(buffer.Enqueue(Envelopes.Create(StreamOp.Heartbeat, key: null)));

        CoalescedBatch batch = buffer.FlushNow();

        Assert.Equal(new long[] { 1, 2 }, batch.Signals.Select(s => s.Seq).ToArray());
        Assert.Equal(new[] { "b", "a" }, batch.ResyncTopics.ToArray());
        Assert.False(batch.IsEmpty);

        // Resync dedupe is per batch.
        buffer.Enqueue(Envelopes.Create(StreamOp.Resync, key: null, topic: "b"));
        Assert.Equal(new[] { "b" }, buffer.FlushNow().ResyncTopics.ToArray());
    }

    [Fact]
    public void FlushNow_RaisesOnBatchOnlyForNonEmptyBatches()
    {
        using StreamCoalescingBuffer buffer = Create();
        var batches = new List<CoalescedBatch>();
        buffer.OnBatch += batches.Add;

        Assert.Same(CoalescedBatch.Empty, buffer.FlushNow());
        Assert.Empty(batches);
        Assert.Equal(0, buffer.FlushedBatchCount);

        buffer.Enqueue(Envelopes.Create(StreamOp.Upsert));
        CoalescedBatch flushed = buffer.FlushNow();

        Assert.Same(flushed, Assert.Single(batches));
    }

    [Fact]
    public void Dispose_StopsAcceptingEnvelopes()
    {
        StreamCoalescingBuffer buffer = Create();
        buffer.Dispose();
        buffer.Dispose();

        Assert.False(buffer.Enqueue(Envelopes.Create(StreamOp.Upsert)));
        Assert.Throws<ObjectDisposedException>(buffer.StartTimer);
    }

    [Fact]
    public void UpsertFollowedByPatch_PreservesUpsertOpAndMergesJsonObjects()
    {
        using StreamCoalescingBuffer buffer = Create();
        buffer.Enqueue(Envelopes.Create(StreamOp.Upsert, key: "k1", version: 5, payload: "{\"a\":1,\"b\":2}"));
        buffer.Enqueue(Envelopes.Create(StreamOp.Patch, key: "k1", version: 6, payload: "{\"b\":20,\"c\":3}"));

        CoalescedBatch batch = buffer.FlushNow();

        Assert.Equal(1, buffer.CoalescedCount);
        StreamEnvelope merged = Assert.Single(batch.Upserts);
        Assert.Empty(batch.Patches);
        Assert.Equal(StreamOp.Upsert, merged.Op);
        Assert.Equal(6, merged.Version);
        Assert.Equal("{\"a\":1,\"b\":20,\"c\":3}", merged.PayloadJson);
    }

    [Fact]
    public void Constructor_ValidatesOptions()
    {
        Assert.Throws<ArgumentOutOfRangeException>(() => new StreamCoalescingBuffer(new StreamCoalescingOptions { FlushInterval = TimeSpan.Zero, AutoStartTimer = false }));
        Assert.Throws<ArgumentOutOfRangeException>(() => new StreamCoalescingBuffer(new StreamCoalescingOptions { TombstoneTtl = TimeSpan.FromSeconds(-1), AutoStartTimer = false }));
        Assert.Throws<ArgumentOutOfRangeException>(() => new StreamCoalescingBuffer(new StreamCoalescingOptions { MaxTrackedKeys = 0, AutoStartTimer = false }));
        Assert.Equal(50_000, new StreamCoalescingOptions().MaxTrackedKeys);
    }

    private StreamCoalescingBuffer Create(Action<StreamCoalescingOptions>? configure = null)
    {
        var options = new StreamCoalescingOptions { AutoStartTimer = false, Clock = _clock.Read };
        configure?.Invoke(options);
        return new StreamCoalescingBuffer(options);
    }
}
