using System;
using System.Globalization;

namespace StreamFlow.Abstractions;

/// <summary>
/// Immutable <c>epoch:seq</c> cursor uniquely identifying an event position across server restarts.
/// </summary>
public readonly struct StreamCursor : IEquatable<StreamCursor>
{
    public StreamCursor(string epoch, long seq)
    {
        if (string.IsNullOrEmpty(epoch))
        {
            throw new ArgumentException("Epoch must not be null or empty.", nameof(epoch));
        }

        if (seq < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(seq), "Sequence must be non-negative.");
        }

        Epoch = epoch;
        Seq = seq;
    }

    public string Epoch { get; }

    public long Seq { get; }

    public string ToWireId() => string.Concat(Epoch, ":", Seq.ToString(CultureInfo.InvariantCulture));

    public static bool TryParse(string? value, out StreamCursor cursor)
    {
        cursor = default;
        if (string.IsNullOrWhiteSpace(value))
        {
            return false;
        }

        int sep = value!.LastIndexOf(':');
        if (sep <= 0 || sep >= value.Length - 1)
        {
            return false;
        }

        string epoch = value.Substring(0, sep).Trim();
        string seqText = value.Substring(sep + 1).Trim();
        if (epoch.Length == 0 || !long.TryParse(seqText, NumberStyles.None, CultureInfo.InvariantCulture, out long seq))
        {
            return false;
        }

        cursor = new StreamCursor(epoch, seq);
        return true;
    }

    public bool Equals(StreamCursor other) =>
        Seq == other.Seq && string.Equals(Epoch, other.Epoch, StringComparison.Ordinal);

    public override bool Equals(object? obj) => obj is StreamCursor other && Equals(other);

    public override int GetHashCode()
    {
        unchecked
        {
            int hash = 17;
            hash = (hash * 31) + (Epoch != null ? StringComparer.Ordinal.GetHashCode(Epoch) : 0);
            hash = (hash * 31) + Seq.GetHashCode();
            return hash;
        }
    }

    public static bool operator ==(StreamCursor left, StreamCursor right) => left.Equals(right);

    public static bool operator !=(StreamCursor left, StreamCursor right) => !left.Equals(right);

    public override string ToString() => ToWireId();
}
