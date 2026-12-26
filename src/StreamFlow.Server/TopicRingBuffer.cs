using System;
using StreamFlow.Abstractions;

namespace StreamFlow.Server;

/// <summary>
/// Thread-safe circular buffer of pre-serialized frames for a single topic, keyed by a monotonic sequence within an epoch.
/// </summary>
public sealed class TopicRingBuffer
{
    private const int MaxEpochLength = 64;

    private readonly object _gate = new();
    private readonly int _capacity;
    private SerializedStreamFrame?[]? _frames;
    private long _seq;
    private long _oldestSeq = 1;

    /// <summary>
    /// Creates a buffer with a random 12-character lowercase hex epoch.
    /// </summary>
    public TopicRingBuffer(string topic, int capacity)
        : this(topic, capacity, null)
    {
    }

    /// <summary>
    /// Creates a buffer with an explicit epoch (useful for deterministic tests); <see langword="null"/> generates a random epoch.
    /// </summary>
    public TopicRingBuffer(string topic, int capacity, string? epoch)
    {
        if (string.IsNullOrWhiteSpace(topic))
        {
            throw new ArgumentException("Topic must not be null or whitespace.", nameof(topic));
        }

        if (capacity <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(capacity), "Capacity must be greater than zero.");
        }

        Topic = topic;
        Epoch = epoch is null ? NewEpoch() : ValidateEpoch(epoch);
        _capacity = capacity;
    }

    /// <summary>Topic this buffer belongs to.</summary>
    public string Topic { get; }

    /// <summary>Epoch identifying this buffer instance; changes whenever the buffer is recreated.</summary>
    public string Epoch { get; }

    /// <summary>Maximum number of frames retained.</summary>
    public int Capacity => _capacity;

    /// <summary>Last assigned sequence number (0 when empty).</summary>
    public long Seq
    {
        get
        {
            lock (_gate)
            {
                return _seq;
            }
        }
    }

    /// <summary>Oldest sequence number still retained.</summary>
    public long OldestSeq
    {
        get
        {
            lock (_gate)
            {
                return _oldestSeq;
            }
        }
    }

    /// <summary>Current <c>(epoch, seq)</c> cursor.</summary>
    public StreamCursor CurrentCursor
    {
        get
        {
            lock (_gate)
            {
                return new StreamCursor(Epoch, _seq);
            }
        }
    }

    /// <summary>
    /// Assigns the next sequence number, serializes the frame exactly once, and stores it.
    /// </summary>
    public SerializedStreamFrame Append(StreamPublishRequest req, IStreamSerializer serializer)
    {
        ArgumentNullException.ThrowIfNull(req);
        ArgumentNullException.ThrowIfNull(serializer);

        if (!string.Equals(req.Topic, Topic, StringComparison.Ordinal))
        {
            throw new ArgumentException($"Request topic '{req.Topic}' does not match buffer topic '{Topic}'.", nameof(req));
        }

        DateTimeOffset timestamp = (req.TimestampUtc ?? DateTimeOffset.UtcNow).ToUniversalTime();

        lock (_gate)
        {
            long seq = _seq + 1;
            var envelope = new StreamEnvelope(Topic, Epoch, seq, req.Op, req.Key, req.Version, req.Origin, timestamp, req.PayloadJson);
            byte[] bytes = serializer.SerializeSseFrame(envelope);
            var frame = new SerializedStreamFrame(envelope, bytes);

            // Lazily allocate the ring array on first publish so empty/probe topics do not consume 8 KB+ upfront.
            SerializedStreamFrame?[] frames = _frames ??= new SerializedStreamFrame?[_capacity];

            // Commit only after serialization succeeded so a serializer failure never burns a sequence number.
            _seq = seq;
            frames[(int)((seq - 1) % frames.Length)] = frame;
            long oldest = seq - frames.Length + 1;
            _oldestSeq = oldest > 1 ? oldest : 1;
            return frame;
        }
    }

    /// <summary>
    /// Attempts to return the frames after <paramref name="clientSeq"/> for the given epoch.
    /// </summary>
    public ReplayResult TryReplay(string? clientEpoch, long clientSeq)
    {
        lock (_gate)
        {
            var cursor = new StreamCursor(Epoch, _seq);

            if (!string.Equals(clientEpoch, Epoch, StringComparison.Ordinal))
            {
                return new ReplayResult(ReplayStatus.RequireResync, Array.Empty<SerializedStreamFrame>(), cursor);
            }

            if (clientSeq == _seq)
            {
                return new ReplayResult(ReplayStatus.UpToDate, Array.Empty<SerializedStreamFrame>(), cursor);
            }

            if (clientSeq > _seq || clientSeq < 0)
            {
                return new ReplayResult(ReplayStatus.RequireResync, Array.Empty<SerializedStreamFrame>(), cursor);
            }

            if (_oldestSeq <= clientSeq + 1 && _frames is not null)
            {
                int count = (int)(_seq - clientSeq);
                var frames = new SerializedStreamFrame[count];
                for (int i = 0; i < count; i++)
                {
                    long seq = clientSeq + 1 + i;
                    frames[i] = _frames[(int)((seq - 1) % _frames.Length)]!;
                }

                return new ReplayResult(ReplayStatus.Replayed, frames, cursor);
            }

            return new ReplayResult(ReplayStatus.RequireResync, Array.Empty<SerializedStreamFrame>(), cursor);
        }
    }

    private static string NewEpoch() => Guid.NewGuid().ToString("N").Substring(0, 12);

    private static string ValidateEpoch(string epoch)
    {
        if (epoch.Length == 0 || epoch.Length > MaxEpochLength)
        {
            throw new ArgumentException($"Epoch must be 1..{MaxEpochLength} characters.", nameof(epoch));
        }

        foreach (char c in epoch)
        {
            bool ok = (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_';
            if (!ok)
            {
                throw new ArgumentException("Epoch may contain only ASCII letters, digits, '-' and '_'.", nameof(epoch));
            }
        }

        return epoch;
    }
}
