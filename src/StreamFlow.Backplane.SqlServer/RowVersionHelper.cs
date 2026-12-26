using System;
using System.Buffers.Binary;

namespace StreamFlow.Backplane.SqlServer;

/// <summary>
/// Helpers for 8-byte SQL Server <c>rowversion</c> values (big-endian unsigned integers).
/// </summary>
public static class RowVersionHelper
{
    /// <summary>Length of a <c>rowversion</c> value in bytes.</summary>
    public const int Length = 8;

    /// <summary>A new all-zero rowversion (a fresh array on every access so callers cannot corrupt a shared value).</summary>
    public static byte[] Zero => new byte[Length];

    /// <summary>Compares two rowversions as big-endian unsigned 64-bit integers.</summary>
    public static int Compare(byte[] a, byte[] b)
    {
        ulong x = ToUInt64(a, nameof(a));
        ulong y = ToUInt64(b, nameof(b));
        return x.CompareTo(y);
    }

    /// <summary>Returns <see langword="true"/> when <paramref name="candidate"/> is strictly greater than <paramref name="watermark"/>.</summary>
    public static bool IsGreaterThan(byte[] candidate, byte[] watermark) => Compare(candidate, watermark) > 0;

    /// <summary>Formats as <c>0x</c> followed by 16 uppercase hex digits.</summary>
    public static string ToHex(byte[] value)
    {
        ToUInt64(value, nameof(value));
        return "0x" + Convert.ToHexString(value);
    }

    /// <summary>Parses 16 hex digits, with or without a <c>0x</c> prefix.</summary>
    public static byte[] FromHex(string hex)
    {
        ArgumentNullException.ThrowIfNull(hex);
        ReadOnlySpan<char> span = hex.AsSpan().Trim();
        if (span.StartsWith("0x", StringComparison.OrdinalIgnoreCase))
        {
            span = span.Slice(2);
        }

        if (span.Length != Length * 2)
        {
            throw new FormatException("A rowversion must be exactly 16 hex digits.");
        }

        return Convert.FromHexString(span);
    }

    /// <summary>Converts to a big-endian unsigned integer.</summary>
    public static ulong ToUInt64(byte[] value) => ToUInt64(value, nameof(value));

    /// <summary>Converts a big-endian unsigned integer to a rowversion.</summary>
    public static byte[] FromUInt64(ulong value)
    {
        var bytes = new byte[Length];
        BinaryPrimitives.WriteUInt64BigEndian(bytes, value);
        return bytes;
    }

    private static ulong ToUInt64(byte[] value, string paramName)
    {
        ArgumentNullException.ThrowIfNull(value, paramName);
        if (value.Length != Length)
        {
            throw new ArgumentException("A rowversion must be exactly 8 bytes.", paramName);
        }

        return BinaryPrimitives.ReadUInt64BigEndian(value);
    }
}
