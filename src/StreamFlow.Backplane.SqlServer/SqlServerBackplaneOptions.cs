using System;
using System.Text.RegularExpressions;

namespace StreamFlow.Backplane.SqlServer;

/// <summary>
/// Configuration for the SQL Server 2012+ StreamFlow backplane.
/// </summary>
public sealed partial class SqlServerBackplaneOptions
{
    /// <summary>Maximum identifier length that still leaves room for the <c>IX_{table}_RowVer</c> index name (128 chars).</summary>
    public const int MaxIdentifierLength = 100;

    /// <summary>SQL Server connection string used by the poller and standalone appends.</summary>
    public string ConnectionString { get; set; } = string.Empty;

    /// <summary>Schema of the event table. Must match <c>^[A-Za-z_][A-Za-z0-9_]*$</c>.</summary>
    public string Schema { get; set; } = "dbo";

    /// <summary>Event table name. Must match <c>^[A-Za-z_][A-Za-z0-9_]*$</c>.</summary>
    public string TableName { get; set; } = "StreamFlowEvents";

    /// <summary>Maximum rows read per poll.</summary>
    public int BatchSize { get; set; } = 256;

    /// <summary>Maximum delay between polls when no wake-up signal arrives.</summary>
    public TimeSpan PollInterval { get; set; } = TimeSpan.FromMilliseconds(250);

    /// <summary>Rows older than this many minutes are pruned.</summary>
    public int RetentionMinutes { get; set; } = 1440;

    /// <summary>Interval between prune passes.</summary>
    public TimeSpan PruneInterval { get; set; } = TimeSpan.FromMinutes(5);

    /// <summary>Rows deleted per prune statement.</summary>
    public int PruneBatchSize { get; set; } = 1000;

    /// <summary>When <see langword="true"/>, the hosted service runs the idempotent DDL at startup.</summary>
    public bool AutoCreateSchema { get; set; }

    /// <summary>Returns <see langword="true"/> when <paramref name="identifier"/> is a safe, unquoted SQL identifier.</summary>
    public static bool IsValidIdentifier(string? identifier) =>
        !string.IsNullOrEmpty(identifier)
        && identifier.Length <= MaxIdentifierLength
        && IdentifierRegex().IsMatch(identifier);

    /// <summary>Throws <see cref="ArgumentException"/> unless <paramref name="identifier"/> is a safe SQL identifier.</summary>
    public static string EnsureValidIdentifier(string? identifier, string paramName)
    {
        if (!IsValidIdentifier(identifier))
        {
            throw new ArgumentException(
                $"'{identifier}' is not a valid SQL identifier. Expected ^[A-Za-z_][A-Za-z0-9_]*$ and at most {MaxIdentifierLength} characters.",
                paramName);
        }

        return identifier!;
    }

    /// <summary>Validates all values; throws <see cref="ArgumentException"/> on the first invalid one.</summary>
    public void Validate()
    {
        if (string.IsNullOrWhiteSpace(ConnectionString))
        {
            throw new ArgumentException("ConnectionString is required.", nameof(ConnectionString));
        }

        EnsureValidIdentifier(Schema, nameof(Schema));
        EnsureValidIdentifier(TableName, nameof(TableName));

        if (BatchSize <= 0 || BatchSize > 10_000)
        {
            throw new ArgumentException("BatchSize must be between 1 and 10000.", nameof(BatchSize));
        }

        if (PollInterval <= TimeSpan.Zero)
        {
            throw new ArgumentException("PollInterval must be greater than zero.", nameof(PollInterval));
        }

        if (RetentionMinutes <= 0)
        {
            throw new ArgumentException("RetentionMinutes must be greater than zero.", nameof(RetentionMinutes));
        }

        if (PruneInterval <= TimeSpan.Zero)
        {
            throw new ArgumentException("PruneInterval must be greater than zero.", nameof(PruneInterval));
        }

        if (PruneBatchSize <= 0)
        {
            throw new ArgumentException("PruneBatchSize must be greater than zero.", nameof(PruneBatchSize));
        }
    }

    [GeneratedRegex(@"^[A-Za-z_][A-Za-z0-9_]*\z", RegexOptions.CultureInvariant)]
    private static partial Regex IdentifierRegex();
}
