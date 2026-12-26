using System;
using System.Collections.Generic;
using System.Text.Json;
using StreamFlow.Abstractions;

namespace StreamFlow.Demo.Server;

/// <summary>Immutable order row exposed by the demo snapshot and full-row upserts.</summary>
public sealed record DemoOrder(
    string Code,
    string Customer,
    string Warehouse,
    string Status,
    int Quantity,
    decimal Amount,
    long Version,
    DateTimeOffset UpdatedUtc);

/// <summary>Result of a single store mutation, ready to be published to the <c>orders</c> topic.</summary>
public readonly record struct DemoMutation(string Key, StreamOp Op, long Version, string PayloadJson, bool IsStale);

/// <summary>
/// Thread-safe in-memory order store pre-seeded with 25 rows (<c>ORD-0001</c> .. <c>ORD-0025</c>).
/// </summary>
public sealed class DemoOrderStore
{
    public const int RowCount = 25;

    private static readonly string[] s_statuses = { "Pending", "Packing", "Shipped", "Delivered" };
    private static readonly string[] s_warehouses = { "WH-North", "WH-Central", "WH-South", "WH-East" };
    private static readonly string[] s_customers =
    {
        "Northwind Traders", "Contoso Retail", "Fabrikam Industries", "Adventure Works", "Tailspin Supply",
        "Wide World Importers", "Litware Systems", "Proseware Labs", "Coho Logistics", "Fourth Coffee",
        "Alpine Ski House", "Blue Yonder Freight", "Margie's Travel", "Woodgrove Foods", "Lucerne Publishing",
        "Trey Research", "Graphic Design Institute", "Humongous Insurance", "VanArsdel Outfitters", "Relecloud Media",
        "Southridge Video", "City Power & Light", "Bellows College Store", "Consolidated Messenger", "Wingtip Toys"
    };

    private static readonly JsonSerializerOptions s_json = new(JsonSerializerDefaults.Web);

    private readonly object _gate = new();
    private readonly DemoOrder[] _rows = new DemoOrder[RowCount];
    private readonly decimal[] _unitPrices = new decimal[RowCount];
    private readonly Random _random = new(20260101);
    private long _mutationCount;

    public DemoOrderStore()
    {
        DateTimeOffset now = DateTimeOffset.UtcNow;
        for (int i = 0; i < RowCount; i++)
        {
            decimal unitPrice = 12.50m + (i * 3.75m);
            int quantity = 4 + ((i * 7) % 37);
            _unitPrices[i] = unitPrice;
            _rows[i] = new DemoOrder(
                Code: $"ORD-{i + 1:0000}",
                Customer: s_customers[i],
                Warehouse: s_warehouses[i % s_warehouses.Length],
                Status: s_statuses[i % s_statuses.Length],
                Quantity: quantity,
                Amount: quantity * unitPrice,
                Version: 1,
                UpdatedUtc: now.AddSeconds(-(RowCount - i) * 37));
        }
    }

    /// <summary>Returns a copy of all rows sorted by <see cref="DemoOrder.Code"/>.</summary>
    public IReadOnlyList<DemoOrder> GetSnapshot()
    {
        lock (_gate)
        {
            var copy = new List<DemoOrder>(_rows);
            copy.Sort(static (a, b) => string.CompareOrdinal(a.Code, b.Code));
            return copy;
        }
    }

    /// <summary>
    /// Mutates the row at <paramref name="keyIndex"/> (modulo <see cref="RowCount"/>) and returns the event to publish.
    /// When <paramref name="allowStale"/> is <see langword="true"/>, the stored row is left untouched and a full-row
    /// <see cref="StreamOp.Upsert"/> carrying an older version is returned, exercising the client stale-drop guard.
    /// </summary>
    public DemoMutation ApplyMutation(int keyIndex, bool allowStale)
    {
        int index = ((keyIndex % RowCount) + RowCount) % RowCount;

        lock (_gate)
        {
            DemoOrder row = _rows[index];

            if (allowStale)
            {
                DemoOrder stale = row with { Version = Math.Max(1, row.Version - 1) };
                return new DemoMutation(row.Code, StreamOp.Upsert, stale.Version, JsonSerializer.Serialize(stale, s_json), IsStale: true);
            }

            int statusIndex = Array.IndexOf(s_statuses, row.Status);
            string status = s_statuses[(statusIndex + 1) % s_statuses.Length];
            int quantity = Math.Clamp(row.Quantity + _random.Next(-6, 7), 1, 120);
            DemoOrder next = row with
            {
                Status = status,
                Quantity = quantity,
                Amount = quantity * _unitPrices[index],
                Version = row.Version + 1,
                UpdatedUtc = DateTimeOffset.UtcNow
            };
            _rows[index] = next;

            bool asPatch = (_mutationCount++ & 1) == 1;
            string payload = asPatch
                ? JsonSerializer.Serialize(new DemoOrderPatch(next.Status, next.Quantity, next.Amount, next.Version, next.UpdatedUtc), s_json)
                : JsonSerializer.Serialize(next, s_json);

            return new DemoMutation(next.Code, asPatch ? StreamOp.Patch : StreamOp.Upsert, next.Version, payload, IsStale: false);
        }
    }

    private sealed record DemoOrderPatch(string Status, int Quantity, decimal Amount, long Version, DateTimeOffset UpdatedUtc);
}
