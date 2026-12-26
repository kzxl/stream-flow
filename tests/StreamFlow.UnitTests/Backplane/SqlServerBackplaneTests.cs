using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using StreamFlow.Abstractions;
using StreamFlow.Backplane.SqlServer;
using StreamFlow.Server;
using StreamFlow.UnitTests.Infrastructure;
using Xunit;

namespace StreamFlow.UnitTests.Backplane;

public sealed class SqlIdentifierAndQueryTests
{
    [Theory]
    [InlineData("dbo")]
    [InlineData("_private")]
    [InlineData("StreamFlowEvents2")]
    [InlineData("A")]
    public void IsValidIdentifier_AcceptsSafeIdentifiers(string identifier)
    {
        Assert.True(SqlServerBackplaneOptions.IsValidIdentifier(identifier));
    }

    [Theory]
    [InlineData("dbo; DROP TABLE")]
    [InlineData("dbo; DROP TABLE Users;--")]
    [InlineData("my table")]
    [InlineData("my-table")]
    [InlineData("1table")]
    [InlineData("[dbo]")]
    [InlineData("dbo.events")]
    [InlineData("tab'le")]
    [InlineData("")]
    [InlineData(null)]
    public void IsValidIdentifier_RejectsInjectionAndInvalidIdentifiers(string? identifier)
    {
        Assert.False(SqlServerBackplaneOptions.IsValidIdentifier(identifier));
        Assert.Throws<ArgumentException>(() => SqlServerBackplaneOptions.EnsureValidIdentifier(identifier, "id"));
    }

    [Fact]
    public void IsValidIdentifier_EnforcesMaximumLength()
    {
        Assert.True(SqlServerBackplaneOptions.IsValidIdentifier(new string('a', SqlServerBackplaneOptions.MaxIdentifierLength)));
        Assert.False(SqlServerBackplaneOptions.IsValidIdentifier(new string('a', SqlServerBackplaneOptions.MaxIdentifierLength + 1)));
    }

    [Theory]
    [InlineData("dbo; DROP TABLE", "Events")]
    [InlineData("dbo", "Events; DROP TABLE x")]
    [InlineData("my schema", "Events")]
    [InlineData("dbo", "my-events")]
    public void SchemaAndQueries_RejectUnsafeIdentifiers(string schema, string table)
    {
        Assert.Throws<ArgumentException>(() => new SqlStreamQueries(schema, table));
        Assert.Throws<ArgumentException>(() => SqlStreamSchema.GetCreateTableSql(schema, table));

        var options = new SqlServerBackplaneOptions { ConnectionString = "Server=.;Database=x", Schema = schema, TableName = table };
        Assert.Throws<ArgumentException>(options.Validate);
    }

    [Fact]
    public void Options_ValidateChecksAllValues()
    {
        var valid = new SqlServerBackplaneOptions { ConnectionString = "Server=.;Database=x" };
        valid.Validate();

        Assert.Throws<ArgumentException>(new SqlServerBackplaneOptions().Validate);
        Assert.Throws<ArgumentException>(new SqlServerBackplaneOptions { ConnectionString = "x", BatchSize = 0 }.Validate);
        Assert.Throws<ArgumentException>(new SqlServerBackplaneOptions { ConnectionString = "x", BatchSize = 10_001 }.Validate);
        Assert.Throws<ArgumentException>(new SqlServerBackplaneOptions { ConnectionString = "x", PollInterval = TimeSpan.Zero }.Validate);
        Assert.Throws<ArgumentException>(new SqlServerBackplaneOptions { ConnectionString = "x", RetentionMinutes = 0 }.Validate);
        Assert.Throws<ArgumentException>(new SqlServerBackplaneOptions { ConnectionString = "x", PruneBatchSize = 0 }.Validate);
    }

    [Fact]
    public void ReadBatchSql_IsGatedByMinActiveRowVersionAndParameterized()
    {
        var queries = new SqlStreamQueries("rt", "Events");

        Assert.Equal("[rt].[Events]", queries.QualifiedTable);
        Assert.Contains("MIN_ACTIVE_ROWVERSION()", queries.ReadBatchSql, StringComparison.Ordinal);
        Assert.Contains("RowVer > @LastRowVer", queries.ReadBatchSql, StringComparison.Ordinal);
        Assert.Contains("DECLARE @SafeRowVer BINARY(8) = MIN_ACTIVE_ROWVERSION();", queries.ReadBatchSql, StringComparison.Ordinal);
        Assert.Contains("RowVer < @SafeRowVer", queries.ReadBatchSql, StringComparison.Ordinal);
        Assert.Contains("TOP (@BatchSize)", queries.ReadBatchSql, StringComparison.Ordinal);
        Assert.Contains("ORDER BY RowVer ASC", queries.ReadBatchSql, StringComparison.Ordinal);
        Assert.Contains("FROM [rt].[Events]", queries.ReadBatchSql, StringComparison.Ordinal);

        Assert.Contains("MIN_ACTIVE_ROWVERSION()", queries.GetInitialWatermarkSql, StringComparison.Ordinal);
        Assert.Contains("@Topic", queries.InsertEventSql, StringComparison.Ordinal);
        Assert.Contains("@PayloadJson", queries.InsertEventSql, StringComparison.Ordinal);
        Assert.Contains("SYSUTCDATETIME()", queries.InsertEventSql, StringComparison.Ordinal);
        Assert.DoesNotContain("@CreatedAtUtc", queries.InsertEventSql, StringComparison.Ordinal);
        Assert.Contains("@CutoffUtc", queries.PruneOldEventsSql, StringComparison.Ordinal);
        Assert.Contains("TOP (@BatchSize)", queries.PruneOldEventsSql, StringComparison.Ordinal);
    }

    [Fact]
    public void CreateTableSql_IsIdempotentAndUsesValidatedIdentifiers()
    {
        string ddl = SqlStreamSchema.GetCreateTableSql("rt", "Events");

        Assert.Contains("IF SCHEMA_ID(N'rt') IS NULL", ddl, StringComparison.Ordinal);
        Assert.Contains("IF OBJECT_ID(N'[rt].[Events]', N'U') IS NULL", ddl, StringComparison.Ordinal);
        Assert.Contains("RowVer ROWVERSION NOT NULL", ddl, StringComparison.Ordinal);
        Assert.Contains("CREATE NONCLUSTERED INDEX [IX_Events_RowVer]", ddl, StringComparison.Ordinal);
        Assert.DoesNotContain("\nGO", ddl, StringComparison.Ordinal);
        Assert.Equal(ddl, new SqlStreamQueries("rt", "Events").CreateTableSql);
    }
}

public sealed class RowVersionHelperTests
{
    [Fact]
    public void Compare_IsBigEndianUnsigned()
    {
        byte[] ff = RowVersionHelper.FromHex("0xFF00000000000000");
        byte[] sevenF = RowVersionHelper.FromHex("0x7F00000000000000");

        // A signed or little-endian comparison would invert these.
        Assert.True(RowVersionHelper.Compare(ff, sevenF) > 0);
        Assert.True(RowVersionHelper.IsGreaterThan(ff, sevenF));
        Assert.False(RowVersionHelper.IsGreaterThan(sevenF, ff));

        byte[] lowFf = RowVersionHelper.FromHex("00000000000000FF");
        byte[] highOne = RowVersionHelper.FromHex("0000000000000100");
        Assert.True(RowVersionHelper.Compare(highOne, lowFf) > 0);

        byte[] lowByte7F = RowVersionHelper.FromHex("000000000000007F");
        Assert.True(RowVersionHelper.Compare(lowFf, lowByte7F) > 0);
    }

    [Fact]
    public void Compare_EqualAndZero()
    {
        byte[] a = RowVersionHelper.FromUInt64(42);
        byte[] b = RowVersionHelper.FromUInt64(42);

        Assert.Equal(0, RowVersionHelper.Compare(a, b));
        Assert.False(RowVersionHelper.IsGreaterThan(a, b));
        Assert.Equal(0, RowVersionHelper.Compare(RowVersionHelper.Zero, new byte[8]));
        Assert.True(RowVersionHelper.IsGreaterThan(RowVersionHelper.FromUInt64(ulong.MaxValue), RowVersionHelper.FromUInt64(ulong.MaxValue - 1)));
    }

    [Fact]
    public void Zero_IsFreshArrayEachTime()
    {
        byte[] zero = RowVersionHelper.Zero;
        zero[0] = 0xFF;

        Assert.Equal(new byte[8], RowVersionHelper.Zero);
        Assert.NotSame(RowVersionHelper.Zero, RowVersionHelper.Zero);
    }

    [Theory]
    [InlineData(0UL, "0x0000000000000000")]
    [InlineData(0xFFUL, "0x00000000000000FF")]
    [InlineData(0x0102030405060708UL, "0x0102030405060708")]
    [InlineData(ulong.MaxValue, "0xFFFFFFFFFFFFFFFF")]
    public void Hex_RoundTrip(ulong value, string hex)
    {
        byte[] bytes = RowVersionHelper.FromUInt64(value);

        Assert.Equal(hex, RowVersionHelper.ToHex(bytes));
        Assert.Equal(bytes, RowVersionHelper.FromHex(hex));
        Assert.Equal(bytes, RowVersionHelper.FromHex(hex.Substring(2).ToLowerInvariant()));
        Assert.Equal(bytes, RowVersionHelper.FromHex("  0X" + hex.Substring(2) + "  "));
        Assert.Equal(value, RowVersionHelper.ToUInt64(bytes));
    }

    [Fact]
    public void FromUInt64_IsBigEndian()
    {
        Assert.Equal(new byte[] { 0, 0, 0, 0, 0, 0, 0, 0x03 }, RowVersionHelper.FromUInt64(3));
    }

    [Theory]
    [InlineData("0x00")]
    [InlineData("000000000000000000")]
    [InlineData("")]
    [InlineData("0xGG00000000000000")]
    public void FromHex_RejectsInvalidInput(string hex)
    {
        Assert.Throws<FormatException>(() => RowVersionHelper.FromHex(hex));
    }

    [Fact]
    public void InvalidLengths_Throw()
    {
        Assert.Throws<ArgumentException>(() => RowVersionHelper.Compare(new byte[7], new byte[8]));
        Assert.Throws<ArgumentException>(() => RowVersionHelper.ToHex(new byte[9]));
        Assert.Throws<ArgumentNullException>(() => RowVersionHelper.Compare(null!, new byte[8]));
        Assert.Throws<ArgumentNullException>(() => RowVersionHelper.FromHex(null!));
    }
}

public sealed class SqlServerStreamBackplaneTests
{
    [Fact]
    public async Task CommitOrderInversion_SpecScenario_ZeroEventsLost()
    {
        // Transaction A (EventId=1, RowVer=0x03) commits AFTER transaction B (EventId=2, RowVer=0x02).
        var store = new InMemorySqlStreamEventStore();
        store.BeginInsert(eventId: 1, rowVer: 0x03);
        store.BeginInsert(eventId: 2, rowVer: 0x02);
        store.Commit(2);

        Assert.Equal(0x03UL, store.MinActiveRowVersion);

        var delivered = new List<StreamPublishRequest>();
        SqlDrainResult first = await SqlServerStreamBackplane.DrainOnceAsync(store, RowVersionHelper.Zero, 100, Collect(delivered));

        Assert.Equal(1, first.Delivered);
        Assert.Equal("0x0000000000000002", RowVersionHelper.ToHex(first.Watermark));
        Assert.Equal(new[] { "e2" }, delivered.Select(r => r.Key).ToArray());

        store.Commit(1);

        SqlDrainResult second = await SqlServerStreamBackplane.DrainOnceAsync(store, first.Watermark, 100, Collect(delivered));

        Assert.Equal(1, second.Delivered);
        Assert.Equal("0x0000000000000003", RowVersionHelper.ToHex(second.Watermark));
        Assert.Equal(new[] { "e2", "e1" }, delivered.Select(r => r.Key).ToArray());

        SqlDrainResult third = await SqlServerStreamBackplane.DrainOnceAsync(store, second.Watermark, 100, Collect(delivered));
        Assert.Equal(0, third.Delivered);
        Assert.Equal(2, delivered.Count);
    }

    [Fact]
    public async Task CommitOrderInversion_LowerRowVerCommitsLate_GatingPreventsLoss_NaiveReaderLosesIt()
    {
        // A holds RowVer 0x02 in an open transaction; B (0x03) commits first.
        static InMemorySqlStreamEventStore Scenario(bool gated)
        {
            var store = new InMemorySqlStreamEventStore { HonourMinActiveRowVersion = gated };
            store.BeginInsert(eventId: 1, rowVer: 0x02);
            store.BeginInsert(eventId: 2, rowVer: 0x03);
            store.Commit(2);
            return store;
        }

        // Gated (MIN_ACTIVE_ROWVERSION) reader: B is held back until A commits, then both arrive in RowVer order.
        InMemorySqlStreamEventStore gatedStore = Scenario(gated: true);
        var gated = new List<StreamPublishRequest>();
        SqlDrainResult g1 = await SqlServerStreamBackplane.DrainOnceAsync(gatedStore, RowVersionHelper.Zero, 100, Collect(gated));
        Assert.Equal(0, g1.Delivered);
        Assert.Equal(RowVersionHelper.Zero, g1.Watermark);

        gatedStore.Commit(1);
        SqlDrainResult g2 = await SqlServerStreamBackplane.DrainOnceAsync(gatedStore, g1.Watermark, 100, Collect(gated));
        Assert.Equal(2, g2.Delivered);
        Assert.Equal(new[] { "e1", "e2" }, gated.Select(r => r.Key).ToArray());

        // Naive reader (no gating): the watermark jumps past 0x02 and A is lost forever.
        InMemorySqlStreamEventStore naiveStore = Scenario(gated: false);
        var naive = new List<StreamPublishRequest>();
        SqlDrainResult n1 = await SqlServerStreamBackplane.DrainOnceAsync(naiveStore, RowVersionHelper.Zero, 100, Collect(naive));
        naiveStore.Commit(1);
        await SqlServerStreamBackplane.DrainOnceAsync(naiveStore, n1.Watermark, 100, Collect(naive));
        Assert.Equal(new[] { "e2" }, naive.Select(r => r.Key).ToArray());
    }

    [Fact]
    public async Task DrainOnce_SortsUnorderedRows_SkipsDuplicatesAndReportsHasMore()
    {
        var store = new FixedRowsStore(
            InMemorySqlStreamEventStore.Row(3, 0x30),
            InMemorySqlStreamEventStore.Row(1, 0x10),
            InMemorySqlStreamEventStore.Row(2, 0x20),
            InMemorySqlStreamEventStore.Row(9, 0x05));

        var delivered = new List<StreamPublishRequest>();
        SqlDrainResult result = await SqlServerStreamBackplane.DrainOnceAsync(store, RowVersionHelper.FromUInt64(0x05), 4, Collect(delivered));

        Assert.Equal(new[] { "e1", "e2", "e3" }, delivered.Select(r => r.Key).ToArray());
        Assert.Equal(3, result.Delivered);
        Assert.Equal(1, result.Skipped);
        Assert.True(result.HasMore);
        Assert.Equal(0x30UL, RowVersionHelper.ToUInt64(result.Watermark));
    }

    [Fact]
    public async Task DrainOnce_EmptyBatch_KeepsWatermark()
    {
        byte[] watermark = RowVersionHelper.FromUInt64(7);

        SqlDrainResult result = await SqlServerStreamBackplane.DrainOnceAsync(new FixedRowsStore(), watermark, 10, Collect(new List<StreamPublishRequest>()));

        Assert.Same(watermark, result.Watermark);
        Assert.Equal(0, result.Delivered);
        Assert.False(result.HasMore);
    }

    [Fact]
    public async Task DrainOnce_PoisonRow_ReportedAndSkippedWhenErrorHandlerSupplied()
    {
        var store = new FixedRowsStore(
            InMemorySqlStreamEventStore.Row(1, 0x01),
            InMemorySqlStreamEventStore.Row(2, 0x02),
            InMemorySqlStreamEventStore.Row(3, 0x03));
        var delivered = new List<string?>();
        var failures = new List<long>();

        SqlDrainResult result = await SqlServerStreamBackplane.DrainOnceAsync(
            store,
            RowVersionHelper.Zero,
            10,
            (req, _) =>
            {
                if (req.Key == "e2")
                {
                    throw new InvalidOperationException("poison");
                }

                delivered.Add(req.Key);
                return Task.CompletedTask;
            },
            (row, _) => failures.Add(row.EventId));

        Assert.Equal(new[] { "e1", "e3" }, delivered.ToArray());
        Assert.Equal(new long[] { 2 }, failures.ToArray());
        Assert.Equal(2, result.Delivered);
        Assert.Equal(0x03UL, RowVersionHelper.ToUInt64(result.Watermark));
    }

    [Fact]
    public async Task DrainOnce_WithoutErrorHandler_PropagatesSoBatchIsReRead()
    {
        var store = new FixedRowsStore(InMemorySqlStreamEventStore.Row(1, 0x01));

        await Assert.ThrowsAsync<InvalidOperationException>(() => SqlServerStreamBackplane.DrainOnceAsync(
            store, RowVersionHelper.Zero, 10, (_, _) => throw new InvalidOperationException("boom")));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => SqlServerStreamBackplane.DrainOnceAsync(
            store, RowVersionHelper.Zero, 0, (_, _) => Task.CompletedTask));
    }

    [Fact]
    public void Row_ToPublishRequest_MapsAllFields()
    {
        var row = new SqlStreamEventRow(5, RowVersionHelper.FromUInt64(9), "t", StreamOp.Patch, "k", 3, "o", "{\"a\":1}", Envelopes.FixedTs);

        StreamPublishRequest request = row.ToPublishRequest();

        Assert.Equal("t", request.Topic);
        Assert.Equal(StreamOp.Patch, request.Op);
        Assert.Equal("k", request.Key);
        Assert.Equal(3, request.Version);
        Assert.Equal("o", request.Origin);
        Assert.Equal("{\"a\":1}", request.PayloadJson);
        Assert.Equal(Envelopes.FixedTs, request.TimestampUtc);
    }

    [Fact]
    public async Task Backplane_PollLoop_DeliversPublishedEventsInRowVerOrder()
    {
        using var wake = new StreamWakeSignal();
        var store = new InMemorySqlStreamEventStore(wake);
        var options = new SqlServerBackplaneOptions { ConnectionString = "Server=unused", PollInterval = TimeSpan.FromMilliseconds(20), BatchSize = 2 };
        await using var backplane = new SqlServerStreamBackplane(options, store, wake);
        var received = new ConcurrentQueue<StreamPublishRequest>();

        await backplane.StartAsync((req, _) =>
        {
            received.Enqueue(req);
            return Task.CompletedTask;
        });
        Assert.True(backplane.IsRunning);
        await Assert.ThrowsAsync<InvalidOperationException>(() => backplane.StartAsync((_, _) => Task.CompletedTask));

        for (int i = 1; i <= 5; i++)
        {
            await backplane.PublishAsync(new StreamPublishRequest("orders", StreamOp.Upsert, "k" + i, i));
        }

        await TestWait.UntilAsync(() => backplane.DeliveredCount == 5, "five rows delivered by the poll loop");

        Assert.Equal(new[] { "k1", "k2", "k3", "k4", "k5" }, received.Select(r => r.Key).ToArray());
        Assert.Equal(5UL, RowVersionHelper.ToUInt64(backplane.Watermark));

        await backplane.StopAsync();
        Assert.False(backplane.IsRunning);
    }

    [Fact]
    public async Task Backplane_StartsFromSafeWatermark_SkippingHistory()
    {
        using var wake = new StreamWakeSignal();
        var store = new InMemorySqlStreamEventStore(wake);
        await store.AppendAsync(new StreamPublishRequest("orders", StreamOp.Signal, "old"));
        var options = new SqlServerBackplaneOptions { ConnectionString = "Server=unused", PollInterval = TimeSpan.FromMilliseconds(20) };
        await using var backplane = new SqlServerStreamBackplane(options, store, wake);
        var received = new ConcurrentQueue<StreamPublishRequest>();

        await backplane.StartAsync((req, _) =>
        {
            received.Enqueue(req);
            return Task.CompletedTask;
        });
        await TestWait.UntilAsync(() => store.ReadCalls > 0, "first poll");

        await backplane.PublishAsync(new StreamPublishRequest("orders", StreamOp.Signal, "new"));
        await TestWait.UntilAsync(() => !received.IsEmpty, "new row delivered");
        await backplane.StopAsync();

        Assert.Equal(new[] { "new" }, received.Select(r => r.Key).ToArray());
    }

    private static Func<StreamPublishRequest, CancellationToken, Task> Collect(List<StreamPublishRequest> sink) =>
        (req, _) =>
        {
            sink.Add(req);
            return Task.CompletedTask;
        };

    private sealed class FixedRowsStore : ISqlStreamEventStore
    {
        private readonly SqlStreamEventRow[] _rows;

        public FixedRowsStore(params SqlStreamEventRow[] rows) => _rows = rows;

        public Task EnsureSchemaAsync(CancellationToken ct = default) => Task.CompletedTask;

        public Task<long> AppendAsync(System.Data.Common.DbConnection connection, System.Data.Common.DbTransaction? transaction, StreamPublishRequest request, CancellationToken ct = default) =>
            throw new NotSupportedException();

        public Task<long> AppendAsync(StreamPublishRequest request, CancellationToken ct = default) => throw new NotSupportedException();

        public void NotifyPublished()
        {
        }

        public Task<IReadOnlyList<SqlStreamEventRow>> ReadAfterAsync(byte[] lastRowVer, int batchSize, CancellationToken ct = default) =>
            Task.FromResult<IReadOnlyList<SqlStreamEventRow>>(_rows);

        public Task<byte[]> GetSafeWatermarkAsync(CancellationToken ct = default) => Task.FromResult(RowVersionHelper.Zero);

        public Task<int> PruneOlderThanAsync(DateTimeOffset cutoffUtc, int batchSize, CancellationToken ct = default) => Task.FromResult(0);
    }
}
