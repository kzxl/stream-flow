using System;
using System.Globalization;
using System.Text;

namespace StreamFlow.Client;

internal enum JsonValueKind
{
    Object,
    Array,
    String,
    Number,
    True,
    False,
    Null
}

/// <summary>
/// Forward-only RFC 8259 tokenizer over a <see cref="string"/>. Allocation is limited to decoded strings.
/// </summary>
internal sealed class JsonTokenReader
{
    internal const int MaxDepth = 256;

    private readonly string _json;
    private int _pos;
    private StringBuilder? _scratch;

    public JsonTokenReader(string json)
    {
        _json = json ?? throw new ArgumentNullException(nameof(json));
    }

    public int Position => _pos;

    public string Source => _json;

    public void SkipWhitespace()
    {
        string s = _json;
        int p = _pos;
        while (p < s.Length)
        {
            char c = s[p];
            if (c == ' ' || c == '\t' || c == '\n' || c == '\r')
            {
                p++;
                continue;
            }

            break;
        }

        _pos = p;
    }

    public JsonValueKind PeekKind()
    {
        SkipWhitespace();
        if (_pos >= _json.Length)
        {
            throw Error("Unexpected end of JSON input.");
        }

        char c = _json[_pos];
        switch (c)
        {
            case '{': return JsonValueKind.Object;
            case '[': return JsonValueKind.Array;
            case '"': return JsonValueKind.String;
            case 't': return JsonValueKind.True;
            case 'f': return JsonValueKind.False;
            case 'n': return JsonValueKind.Null;
            default:
                if (c == '-' || (c >= '0' && c <= '9'))
                {
                    return JsonValueKind.Number;
                }

                throw Error("Unexpected character '" + c + "'.");
        }
    }

    public void ExpectEnd()
    {
        SkipWhitespace();
        if (_pos != _json.Length)
        {
            throw Error("Unexpected trailing content after JSON value.");
        }
    }

    /// <summary>Consumes '{'. Returns false when the object is empty (the closing '}' is consumed too).</summary>
    public bool BeginObject()
    {
        Expect('{');
        SkipWhitespace();
        if (Peek() == '}')
        {
            _pos++;
            return false;
        }

        return true;
    }

    /// <summary>Reads a member name and the following ':'.</summary>
    public string ReadPropertyName()
    {
        SkipWhitespace();
        if (Peek() != '"')
        {
            throw Error("Expected property name string.");
        }

        string name = ReadString();
        SkipWhitespace();
        Expect(':');
        return name;
    }

    /// <summary>After a member value: consumes ',' (returns true) or '}' (returns false).</summary>
    public bool NextObjectMember()
    {
        SkipWhitespace();
        char c = Peek();
        _pos++;
        if (c == ',')
        {
            return true;
        }

        if (c == '}')
        {
            return false;
        }

        _pos--;
        throw Error("Expected ',' or '}' in object.");
    }

    /// <summary>Consumes '['. Returns false when the array is empty (the closing ']' is consumed too).</summary>
    public bool BeginArray()
    {
        Expect('[');
        SkipWhitespace();
        if (Peek() == ']')
        {
            _pos++;
            return false;
        }

        return true;
    }

    /// <summary>After an element: consumes ',' (returns true) or ']' (returns false).</summary>
    public bool NextArrayElement()
    {
        SkipWhitespace();
        char c = Peek();
        _pos++;
        if (c == ',')
        {
            return true;
        }

        if (c == ']')
        {
            return false;
        }

        _pos--;
        throw Error("Expected ',' or ']' in array.");
    }

    public string ReadString()
    {
        SkipWhitespace();
        Expect('"');
        string s = _json;
        int start = _pos;
        int p = start;

        // Fast path: no escapes.
        while (p < s.Length)
        {
            char c = s[p];
            if (c == '"')
            {
                _pos = p + 1;
                return s.Substring(start, p - start);
            }

            if (c == '\\')
            {
                break;
            }

            if (c < 0x20)
            {
                _pos = p;
                throw Error("Unescaped control character in string.");
            }

            p++;
        }

        StringBuilder sb = _scratch ??= new StringBuilder(64);
        sb.Clear();
        sb.Append(s, start, p - start);
        while (true)
        {
            if (p >= s.Length)
            {
                _pos = p;
                throw Error("Unterminated string.");
            }

            char c = s[p];
            if (c == '"')
            {
                _pos = p + 1;
                return sb.ToString();
            }

            if (c < 0x20)
            {
                _pos = p;
                throw Error("Unescaped control character in string.");
            }

            if (c != '\\')
            {
                sb.Append(c);
                p++;
                continue;
            }

            p++;
            if (p >= s.Length)
            {
                _pos = p;
                throw Error("Unterminated escape sequence.");
            }

            char e = s[p++];
            switch (e)
            {
                case '"': sb.Append('"'); break;
                case '\\': sb.Append('\\'); break;
                case '/': sb.Append('/'); break;
                case 'b': sb.Append('\b'); break;
                case 'f': sb.Append('\f'); break;
                case 'n': sb.Append('\n'); break;
                case 'r': sb.Append('\r'); break;
                case 't': sb.Append('\t'); break;
                case 'u':
                    // UTF-16 code units are appended as-is; a high+low surrogate escape pair
                    // (e.g. \uD83D\uDE00) therefore yields the correct supplementary character.
                    sb.Append(ReadHex4(ref p));
                    break;
                default:
                    _pos = p - 1;
                    throw Error("Invalid escape sequence '\\" + e + "'.");
            }
        }
    }

    /// <summary>Reads and validates an RFC 8259 number token, returning its raw text.</summary>
    public string ReadNumberToken()
    {
        SkipWhitespace();
        int start = _pos;
        ScanNumber();
        return _json.Substring(start, _pos - start);
    }

    public long ReadInt64()
    {
        SkipWhitespace();
        int start = _pos;
        bool integral = ScanNumber();
        string token = _json.Substring(start, _pos - start);
        if (integral && long.TryParse(token, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out long value))
        {
            return value;
        }

        if (double.TryParse(token, NumberStyles.Float, CultureInfo.InvariantCulture, out double d)
            && d == Math.Floor(d)
            && d >= -9.2233720368547758E18
            && d < 9.2233720368547758E18)
        {
            return (long)d;
        }

        _pos = start;
        throw Error("Number '" + token + "' is not a 64-bit integer.");
    }

    public bool ReadBoolean()
    {
        JsonValueKind kind = PeekKind();
        if (kind == JsonValueKind.True)
        {
            ExpectLiteral("true");
            return true;
        }

        if (kind == JsonValueKind.False)
        {
            ExpectLiteral("false");
            return false;
        }

        throw Error("Expected boolean.");
    }

    public void ReadNull()
    {
        SkipWhitespace();
        ExpectLiteral("null");
    }

    /// <summary>Validates and skips any JSON value.</summary>
    public void SkipValue() => SkipValue(0);

    /// <summary>Validates and skips any JSON value, returning its verbatim source slice.</summary>
    public string ReadRawValue()
    {
        SkipWhitespace();
        int start = _pos;
        SkipValue(0);
        return _json.Substring(start, _pos - start);
    }

    public FormatException Error(string message) =>
        new FormatException(message + " (position " + _pos.ToString(CultureInfo.InvariantCulture) + ")");

    private void SkipValue(int depth)
    {
        if (depth > MaxDepth)
        {
            throw Error("JSON nesting exceeds maximum depth.");
        }

        switch (PeekKind())
        {
            case JsonValueKind.Object:
                if (BeginObject())
                {
                    do
                    {
                        ReadPropertyName();
                        SkipValue(depth + 1);
                    }
                    while (NextObjectMember());
                }

                break;
            case JsonValueKind.Array:
                if (BeginArray())
                {
                    do
                    {
                        SkipValue(depth + 1);
                    }
                    while (NextArrayElement());
                }

                break;
            case JsonValueKind.String:
                SkipString();
                break;
            case JsonValueKind.Number:
                ScanNumber();
                break;
            case JsonValueKind.True:
                ExpectLiteral("true");
                break;
            case JsonValueKind.False:
                ExpectLiteral("false");
                break;
            default:
                ExpectLiteral("null");
                break;
        }
    }

    private void SkipString()
    {
        Expect('"');
        string s = _json;
        int p = _pos;
        while (p < s.Length)
        {
            char c = s[p];
            if (c == '"')
            {
                _pos = p + 1;
                return;
            }

            if (c < 0x20)
            {
                _pos = p;
                throw Error("Unescaped control character in string.");
            }

            if (c == '\\')
            {
                p++;
                if (p >= s.Length)
                {
                    break;
                }

                char e = s[p++];
                switch (e)
                {
                    case '"':
                    case '\\':
                    case '/':
                    case 'b':
                    case 'f':
                    case 'n':
                    case 'r':
                    case 't':
                        break;
                    case 'u':
                        ReadHex4(ref p);
                        break;
                    default:
                        _pos = p - 1;
                        throw Error("Invalid escape sequence.");
                }

                continue;
            }

            p++;
        }

        _pos = p;
        throw Error("Unterminated string.");
    }

    /// <summary>Scans number grammar <c>-?(0|[1-9]\d*)(\.\d+)?([eE][+-]?\d+)?</c>. Returns true when integral.</summary>
    private bool ScanNumber()
    {
        string s = _json;
        int p = _pos;
        bool integral = true;
        if (p < s.Length && s[p] == '-')
        {
            p++;
        }

        if (p >= s.Length)
        {
            _pos = p;
            throw Error("Invalid number.");
        }

        if (s[p] == '0')
        {
            p++;
        }
        else if (s[p] >= '1' && s[p] <= '9')
        {
            while (p < s.Length && IsDigit(s[p]))
            {
                p++;
            }
        }
        else
        {
            _pos = p;
            throw Error("Invalid number.");
        }

        if (p < s.Length && s[p] == '.')
        {
            integral = false;
            p++;
            int digits = p;
            while (p < s.Length && IsDigit(s[p]))
            {
                p++;
            }

            if (p == digits)
            {
                _pos = p;
                throw Error("Invalid number fraction.");
            }
        }

        if (p < s.Length && (s[p] == 'e' || s[p] == 'E'))
        {
            integral = false;
            p++;
            if (p < s.Length && (s[p] == '+' || s[p] == '-'))
            {
                p++;
            }

            int digits = p;
            while (p < s.Length && IsDigit(s[p]))
            {
                p++;
            }

            if (p == digits)
            {
                _pos = p;
                throw Error("Invalid number exponent.");
            }
        }

        _pos = p;
        return integral;
    }

    private char ReadHex4(ref int p)
    {
        string s = _json;
        if (p + 4 > s.Length)
        {
            _pos = p;
            throw Error("Truncated \\u escape.");
        }

        int value = 0;
        for (int i = 0; i < 4; i++)
        {
            char h = s[p + i];
            int d;
            if (h >= '0' && h <= '9')
            {
                d = h - '0';
            }
            else if (h >= 'a' && h <= 'f')
            {
                d = h - 'a' + 10;
            }
            else if (h >= 'A' && h <= 'F')
            {
                d = h - 'A' + 10;
            }
            else
            {
                _pos = p + i;
                throw Error("Invalid hex digit in \\u escape.");
            }

            value = (value << 4) | d;
        }

        p += 4;
        return (char)value;
    }

    private void ExpectLiteral(string literal)
    {
        if (string.CompareOrdinal(_json, _pos, literal, 0, literal.Length) != 0)
        {
            throw Error("Expected '" + literal + "'.");
        }

        _pos += literal.Length;
    }

    private void Expect(char c)
    {
        if (_pos >= _json.Length || _json[_pos] != c)
        {
            throw Error("Expected '" + c + "'.");
        }

        _pos++;
    }

    private char Peek()
    {
        if (_pos >= _json.Length)
        {
            throw Error("Unexpected end of JSON input.");
        }

        return _json[_pos];
    }

    private static bool IsDigit(char c) => c >= '0' && c <= '9';
}
