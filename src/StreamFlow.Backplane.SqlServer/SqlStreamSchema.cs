namespace StreamFlow.Backplane.SqlServer;

/// <summary>
/// Idempotent SQL Server 2012+ DDL for the StreamFlow event table.
/// </summary>
public static class SqlStreamSchema
{
    /// <summary>
    /// Returns a single batch (no <c>GO</c>) that creates the schema, table, and <c>RowVer</c> index when missing.
    /// Identifiers are validated against <c>^[A-Za-z_][A-Za-z0-9_]*$</c> before interpolation.
    /// </summary>
    public static string GetCreateTableSql(string schema, string tableName)
    {
        string s = SqlServerBackplaneOptions.EnsureValidIdentifier(schema, nameof(schema));
        string t = SqlServerBackplaneOptions.EnsureValidIdentifier(tableName, nameof(tableName));

        return $@"IF SCHEMA_ID(N'{s}') IS NULL
    EXEC(N'CREATE SCHEMA [{s}]');

IF OBJECT_ID(N'[{s}].[{t}]', N'U') IS NULL
BEGIN
    CREATE TABLE [{s}].[{t}]
    (
        EventId BIGINT IDENTITY(1,1) NOT NULL CONSTRAINT [PK_{t}] PRIMARY KEY CLUSTERED,
        RowVer ROWVERSION NOT NULL,
        Topic NVARCHAR(200) NOT NULL,
        Op TINYINT NOT NULL,
        EntityKey NVARCHAR(200) NULL,
        Version BIGINT NOT NULL,
        Origin NVARCHAR(128) NULL,
        PayloadJson NVARCHAR(MAX) NULL,
        CreatedAtUtc DATETIME2(3) NOT NULL
    );
END;

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'IX_{t}_RowVer' AND object_id = OBJECT_ID(N'[{s}].[{t}]'))
    CREATE NONCLUSTERED INDEX [IX_{t}_RowVer] ON [{s}].[{t}] (RowVer);
";
    }
}
