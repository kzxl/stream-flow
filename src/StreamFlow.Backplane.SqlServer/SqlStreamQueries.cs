namespace StreamFlow.Backplane.SqlServer;

/// <summary>
/// Parameterized SQL statements for a validated <c>[schema].[table]</c>. Only identifiers are interpolated; all values are parameters.
/// </summary>
public sealed class SqlStreamQueries
{
    public SqlStreamQueries(string schema, string tableName)
    {
        Schema = SqlServerBackplaneOptions.EnsureValidIdentifier(schema, nameof(schema));
        TableName = SqlServerBackplaneOptions.EnsureValidIdentifier(tableName, nameof(tableName));
        QualifiedTable = $"[{Schema}].[{TableName}]";

        // Compute MIN_ACTIVE_ROWVERSION() in its own statement before the SELECT so RCSI/SNAPSHOT reads cannot
        // observe a snapshot older than the safe rowversion watermark (gap-free despite commit-order inversion).
        ReadBatchSql = $@"DECLARE @SafeRowVer BINARY(8) = MIN_ACTIVE_ROWVERSION();
SELECT TOP (@BatchSize) EventId, RowVer, Topic, Op, EntityKey, Version, Origin, PayloadJson, CreatedAtUtc
FROM {QualifiedTable}
WHERE RowVer > @LastRowVer AND RowVer < @SafeRowVer
ORDER BY RowVer ASC;";

        GetInitialWatermarkSql = $@"DECLARE @SafeRowVer BINARY(8) = MIN_ACTIVE_ROWVERSION();
SELECT ISNULL(MAX(RowVer), 0x0000000000000000)
FROM {QualifiedTable}
WHERE RowVer < @SafeRowVer;";

        InsertEventSql = $@"INSERT INTO {QualifiedTable} (Topic, Op, EntityKey, Version, Origin, PayloadJson, CreatedAtUtc)
VALUES (@Topic, @Op, @EntityKey, @Version, @Origin, @PayloadJson, SYSUTCDATETIME());
SELECT CAST(SCOPE_IDENTITY() AS BIGINT);";

        PruneOldEventsSql = $@"DELETE TOP (@BatchSize) FROM {QualifiedTable}
WHERE CreatedAtUtc < @CutoffUtc;";

        CreateTableSql = SqlStreamSchema.GetCreateTableSql(Schema, TableName);
    }

    public string Schema { get; }

    public string TableName { get; }

    /// <summary>Bracket-quoted <c>[schema].[table]</c>.</summary>
    public string QualifiedTable { get; }

    /// <summary>Parameters: <c>@BatchSize</c> (int), <c>@LastRowVer</c> (binary(8)).</summary>
    public string ReadBatchSql { get; }

    /// <summary>Returns the highest committed-safe <c>RowVer</c> (or zero) to start tailing from.</summary>
    public string GetInitialWatermarkSql { get; }

    /// <summary>
    /// Parameters: <c>@Topic, @Op, @EntityKey, @Version, @Origin, @PayloadJson</c>. <c>CreatedAtUtc</c> is stamped by the
    /// server (<c>SYSUTCDATETIME()</c>) so publisher clock skew cannot trigger premature retention pruning. Returns the new <c>EventId</c>.
    /// </summary>
    public string InsertEventSql { get; }

    /// <summary>Parameters: <c>@BatchSize</c> (int), <c>@CutoffUtc</c> (datetime2).</summary>
    public string PruneOldEventsSql { get; }

    /// <summary>Idempotent DDL from <see cref="SqlStreamSchema.GetCreateTableSql"/>.</summary>
    public string CreateTableSql { get; }
}
