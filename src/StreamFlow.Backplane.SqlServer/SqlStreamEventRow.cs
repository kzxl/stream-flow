using System;
using StreamFlow.Abstractions;

namespace StreamFlow.Backplane.SqlServer;

/// <summary>
/// One row of the StreamFlow event table.
/// </summary>
/// <param name="EventId">Identity value (insert order, not commit order).</param>
/// <param name="RowVer">8-byte big-endian SQL Server <c>rowversion</c>; defines delivery order. Treat as read-only.</param>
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
