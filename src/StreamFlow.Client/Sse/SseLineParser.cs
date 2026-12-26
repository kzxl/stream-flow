using System;
using System.Globalization;
using System.Text;

namespace StreamFlow.Client;

/// <summary>
/// A dispatched Server-Sent Event.
/// </summary>
/// <param name="Id">The last event ID in effect at dispatch time, or <see langword="null"/> when none was set.</param>
/// <param name="EventType">The event type (<c>"message"</c> when no <c>event:</c> field was supplied).</param>
/// <param name="Data">The event data; multiple <c>data:</c> lines are joined with <c>\n</c>.</param>
public sealed record SseEvent(string? Id, string EventType, string Data);

/// <summary>
/// Incremental WHATWG EventSource stream parser. Accepts arbitrary UTF-8 byte chunks or char chunks;
/// line terminators (<c>\n</c>, <c>\r\n</c>, <c>\r</c>) and multi-byte UTF-8 sequences may be split across chunks.
/// </summary>
/// <remarks>Not thread-safe: feed from a single reader at a time.</remarks>
public sealed class SseLineParser
{
    /// <summary>Default event type when no <c>event:</c> field is supplied.</summary>
    public const string DefaultEventType = "message";

    private readonly Action<SseEvent> _onEvent;
    private readonly Action<string>? _onComment;
    private readonly Decoder _decoder = new UTF8Encoding(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: false).GetDecoder();
    private readonly StringBuilder _line = new StringBuilder(256);
    private readonly StringBuilder _data = new StringBuilder(256);
    private char[] _charBuffer = new char[1024];
    private string _eventType = string.Empty;
    private string _lastEventId = string.Empty;
    private bool _pendingCarriageReturn;
    private bool _atStreamStart = true;

    /// <param name="onEvent">Invoked for every dispatched event.</param>
    /// <param name="onComment">Invoked for every comment line (text after ':' with one leading space stripped), e.g. heartbeats.</param>
    public SseLineParser(Action<SseEvent> onEvent, Action<string>? onComment = null)
    {
        _onEvent = onEvent ?? throw new ArgumentNullException(nameof(onEvent));
        _onComment = onComment;
    }

    /// <summary>The last event ID buffer (preserved across dispatches).</summary>
    public string LastEventId => _lastEventId;

    /// <summary>The most recent valid <c>retry:</c> value in milliseconds, if any.</summary>
    public long? RetryMilliseconds { get; private set; }

    /// <summary>Feeds raw UTF-8 bytes.</summary>
    public void Feed(byte[] buffer, int offset, int count)
    {
        ValidateRange(buffer, offset, count);
        if (count == 0)
        {
            return;
        }

        int needed = _decoder.GetCharCount(buffer, offset, count, flush: false);
        if (needed > _charBuffer.Length)
        {
            _charBuffer = new char[Math.Max(needed, _charBuffer.Length * 2)];
        }

        int chars = _decoder.GetChars(buffer, offset, count, _charBuffer, 0, flush: false);
        FeedCore(_charBuffer, 0, chars);
    }

    /// <summary>Feeds decoded characters.</summary>
    public void Feed(char[] buffer, int offset, int count)
    {
        ValidateRange(buffer, offset, count);
        FeedCore(buffer, offset, count);
    }

    /// <summary>Feeds a decoded string chunk.</summary>
    public void Feed(string chunk)
    {
        if (chunk == null)
        {
            throw new ArgumentNullException(nameof(chunk));
        }

        if (chunk.Length == 0)
        {
            return;
        }

        char[] chars = chunk.ToCharArray();
        FeedCore(chars, 0, chars.Length);
    }

    /// <summary>
    /// Discards any partially received line and event (as required at end-of-stream), keeping <see cref="LastEventId"/>.
    /// </summary>
    public void Reset()
    {
        _decoder.Reset();
        _line.Clear();
        _data.Clear();
        _eventType = string.Empty;
        _pendingCarriageReturn = false;
        _atStreamStart = true;
    }

    private void FeedCore(char[] buffer, int offset, int count)
    {
        int end = offset + count;
        int i = offset;

        if (i < end && _atStreamStart)
        {
            _atStreamStart = false;
            if (buffer[i] == '\uFEFF')
            {
                i++;
            }
        }

        if (i < end && _pendingCarriageReturn)
        {
            _pendingCarriageReturn = false;
            if (buffer[i] == '\n')
            {
                i++;
            }
        }

        int runStart = i;
        while (i < end)
        {
            char c = buffer[i];
            if (c != '\n' && c != '\r')
            {
                i++;
                continue;
            }

            _line.Append(buffer, runStart, i - runStart);
            ProcessLine();
            i++;
            if (c == '\r')
            {
                if (i < end)
                {
                    if (buffer[i] == '\n')
                    {
                        i++;
                    }
                }
                else
                {
                    _pendingCarriageReturn = true;
                }
            }

            runStart = i;
        }

        if (runStart < end)
        {
            _line.Append(buffer, runStart, end - runStart);
        }
    }

    private void ProcessLine()
    {
        string line = _line.ToString();
        _line.Clear();

        if (line.Length == 0)
        {
            Dispatch();
            return;
        }

        int colon = line.IndexOf(':');
        if (colon == 0)
        {
            if (_onComment != null)
            {
                int start = line.Length > 1 && line[1] == ' ' ? 2 : 1;
                _onComment(line.Substring(start));
            }

            return;
        }

        string field;
        string value;
        if (colon < 0)
        {
            field = line;
            value = string.Empty;
        }
        else
        {
            field = line.Substring(0, colon);
            int valueStart = colon + 1;
            if (valueStart < line.Length && line[valueStart] == ' ')
            {
                valueStart++;
            }

            value = line.Substring(valueStart);
        }

        switch (field)
        {
            case "event":
                _eventType = value;
                break;
            case "data":
                _data.Append(value).Append('\n');
                break;
            case "id":
                if (value.IndexOf('\0') < 0)
                {
                    _lastEventId = value;
                }

                break;
            case "retry":
                if (value.Length > 0 && IsAsciiDigits(value)
                    && long.TryParse(value, NumberStyles.None, CultureInfo.InvariantCulture, out long retry))
                {
                    RetryMilliseconds = retry;
                }

                break;
        }
    }

    private void Dispatch()
    {
        if (_data.Length == 0)
        {
            _eventType = string.Empty;
            return;
        }

        // Remove the single trailing '\n' appended after the last data line.
        _data.Length--;
        string data = _data.ToString();
        string type = _eventType.Length == 0 ? DefaultEventType : _eventType;
        string? id = _lastEventId.Length == 0 ? null : _lastEventId;
        _data.Clear();
        _eventType = string.Empty;
        _onEvent(new SseEvent(id, type, data));
    }

    private static bool IsAsciiDigits(string value)
    {
        for (int i = 0; i < value.Length; i++)
        {
            if (value[i] < '0' || value[i] > '9')
            {
                return false;
            }
        }

        return true;
    }

    private static void ValidateRange(Array buffer, int offset, int count)
    {
        if (buffer == null)
        {
            throw new ArgumentNullException(nameof(buffer));
        }

        if (offset < 0 || count < 0 || offset > buffer.Length - count)
        {
            throw new ArgumentOutOfRangeException(nameof(count));
        }
    }
}
