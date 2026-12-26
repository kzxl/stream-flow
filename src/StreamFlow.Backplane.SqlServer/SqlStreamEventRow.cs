using System;
using StreamFlow.Abstractions;

namespace StreamFlow.Backplane.SqlServer;

/// <summary>
/// One row of the StreamFlow event table.
/// </summary>
/// <param name="EventId">Identity value (insert order, not commit order).</param>
/// <param name="RowVer">8-byte big-endian SQL Server <c>rowversion</c>; defines delivery order. Treat as read-only.</param>
/// <param name="Topic">Target stream topic.</param>
/// <param name="Op">Operation code.</param>
/// <param name="EntityKey">Optional entity key for delta compaction.</param>
/// <param name="Version">Monotonic entity version for stale-update rejection.</param>
/// <param name="Origin">Optional client mutation identifier for echo suppression.</param>
/// <param name="PayloadJson">Optional raw JSON payload.</param>
/// <param name="CreatedAtUtc">UTC timestamp when the event was recorded.</param>
public sealed record SqlStreamEventRow(
    long EventId,
    byte[] RowVer,
    string Topic,
    StreamOp Op,
    string? EntityKey,
    long Version,
    string? Origin,
    string? PayloadJson,
    DateTimeOffset CreatedAtUtc)
{
    /// <summary>Converts the row into a broker publish request.</summary>
    public StreamPublishRequest ToPublishRequest() =>
        new(Topic, Op, EntityKey, Version, Origin, PayloadJson, CreatedAtUtc);
}
