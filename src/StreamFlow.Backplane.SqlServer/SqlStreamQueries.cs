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

        // MIN_ACTIVE_ROWVERSION() gating: rows at or above it may belong to still-open transactions, so reading only
        // below it guarantees that no lower RowVer can commit later (gap-free despite commit-order inversion).
        ReadBatchSql = $@"SELECT TOP (@BatchSize) EventId, RowVer, Topic, Op, EntityKey, Version, Origin, PayloadJson, CreatedAtUtc
FROM {QualifiedTable}
WHERE RowVer > @LastRowVer AND RowVer < MIN_ACTIVE_ROWVERSION()
ORDER BY RowVer ASC;";

        GetInitialWatermarkSql = $@"SELECT ISNULL(MAX(RowVer), 0x0000000000000000)
FROM {QualifiedTable}
WHERE RowVer < MIN_ACTIVE_ROWVERSION();";

        InsertEventSql = $@"INSERT INTO {QualifiedTable} (Topic, Op, EntityKey, Version, Origin, PayloadJson, CreatedAtUtc)
VALUES (@Topic, @Op, @EntityKey, @Version, @Origin, @PayloadJson, @CreatedAtUtc);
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

    /// <summary>Parameters: <c>@Topic, @Op, @EntityKey, @Version, @Origin, @PayloadJson, @CreatedAtUtc</c>. Returns the new <c>EventId</c>.</summary>
    public string InsertEventSql { get; }

    /// <summary>Parameters: <c>@BatchSize</c> (int), <c>@CutoffUtc</c> (datetime2).</summary>
    public string PruneOldEventsSql { get; }

    /// <summary>Idempotent DDL from <see cref="SqlStreamSchema.GetCreateTableSql"/>.</summary>
    public string CreateTableSql { get; }
}
