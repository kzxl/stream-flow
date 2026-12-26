using System;
using System.Collections.Generic;
using System.Threading;
using StreamFlow.Abstractions;

namespace StreamFlow.Client;

/// <summary>
/// Thread-safe keyed coalescing buffer that turns a high-rate envelope stream into periodic UI batches.
/// Applies self-echo suppression, delete tombstones, and monotonic version guards per <c>(topic, key)</c>.
/// </summary>
/// <remarks>
/// <see cref="OnBatch"/> is raised outside the internal state lock, serialized so batches are delivered in order,
/// and only for non-empty batches.
/// </remarks>
public sealed class StreamCoalescingBuffer : IDisposable
{
    private static readonly TimeSpan PruneInterval = TimeSpan.FromSeconds(1);

    private readonly StreamCoalescingOptions _options;
    private readonly Func<DateTimeOffset> _clock;
    private readonly object _sync = new object();
    private readonly object _raiseLock = new object();

    private readonly Dictionary<string, DateTimeOffset> _origins = new Dictionary<string, DateTimeOffset>(StringComparer.Ordinal);
    private readonly Dictionary<CompositeKey, Tombstone> _tombstones = new Dictionary<CompositeKey, Tombstone>();

    // O(1) LRU version table: most recently used entries live at the tail of _versionOrder.
    private readonly Dictionary<CompositeKey, LinkedListNode<VersionEntry>> _knownVersions = new Dictionary<CompositeKey, LinkedListNode<VersionEntry>>();
    private readonly LinkedList<VersionEntry> _versionOrder = new LinkedList<VersionEntry>();
    private Dictionary<CompositeKey, StreamEnvelope> _pendingByKey = new Dictionary<CompositeKey, StreamEnvelope>();
    private List<StreamEnvelope> _pendingSignals = new List<StreamEnvelope>();
    private List<string> _pendingResync = new List<string>();
    private HashSet<string> _pendingResyncSet = new HashSet<string>(StringComparer.Ordinal);

    private DateTimeOffset _nextPruneAt = DateTimeOffset.MinValue;
    private Timer? _timer;
    private int _timerBusy;
    private int _disposed;

    private long _receivedCount;
    private long _coalescedCount;
    private long _staleDroppedCount;
    private long _echoSuppressedCount;
    private long _flushedBatchCount;

    public StreamCoalescingBuffer(StreamCoalescingOptions? options = null)
    {
        _options = options ?? new StreamCoalescingOptions();
        if (_options.FlushInterval <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "FlushInterval must be positive.");
        }

        if (_options.TombstoneTtl < TimeSpan.Zero || _options.EchoSuppressionTtl < TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "TTL values must not be negative.");
        }

        if (_options.MaxTrackedKeys <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "MaxTrackedKeys must be positive.");
        }

        _clock = _options.Clock ?? (() => DateTimeOffset.UtcNow);
        if (_options.AutoStartTimer)
        {
            StartTimer();
        }
    }

    /// <summary>Raised (outside the state lock) with every non-empty flushed batch.</summary>
    public event Action<CoalescedBatch>? OnBatch;

    /// <summary>Raised when an <see cref="OnBatch"/> handler throws during a timer-driven flush.</summary>
    public event Action<Exception>? OnFlushError;

    /// <summary>Options in effect.</summary>
    public StreamCoalescingOptions Options => _options;

    public long ReceivedCount => Interlocked.Read(ref _receivedCount);

    public long CoalescedCount => Interlocked.Read(ref _coalescedCount);

    public long StaleDroppedCount => Interlocked.Read(ref _staleDroppedCount);

    public long EchoSuppressedCount => Interlocked.Read(ref _echoSuppressedCount);

    public long FlushedBatchCount => Interlocked.Read(ref _flushedBatchCount);

    /// <summary>Number of keyed entries currently pending.</summary>
    public int PendingKeyCount
    {
        get
        {
            lock (_sync)
            {
                return _pendingByKey.Count;
            }
        }
    }

    /// <summary>Number of <c>(topic, key)</c> entries currently tracked by the version guard (bounded by <see cref="StreamCoalescingOptions.MaxTrackedKeys"/>).</summary>
    public int TrackedKeyCount
    {
        get
        {
            lock (_sync)
            {
                return _knownVersions.Count;
            }
        }
    }

    /// <summary>Starts the periodic flush timer (idempotent).</summary>
    public void StartTimer()
    {
        ThrowIfDisposed();
        lock (_sync)
        {
            _timer ??= new Timer(OnTimerTick, null, _options.FlushInterval, _options.FlushInterval);
        }
    }

    /// <summary>Stops the periodic flush timer (idempotent).</summary>
    public void StopTimer()
    {
        Timer? timer;
        lock (_sync)
        {
            timer = _timer;
            _timer = null;
        }

        timer?.Dispose();
    }

    /// <summary>Records a local <c>clientMutationId</c> whose server echo should be suppressed until it expires.</summary>
    public void RecordLocalMutation(string originId)
    {
        if (string.IsNullOrEmpty(originId))
        {
            throw new ArgumentException("Origin id must not be null or empty.", nameof(originId));
        }

        lock (_sync)
        {
            _origins[originId] = _clock() + _options.EchoSuppressionTtl;
        }
    }

    /// <summary>
    /// Adds an envelope to the pending batch. Returns <see langword="false"/> when the envelope was dropped
    /// (self-echo, stale version, tombstoned, heartbeat, or buffer disposed).
    /// </summary>
    public bool Enqueue(StreamEnvelope envelope)
    {
        if (envelope == null)
        {
            throw new ArgumentNullException(nameof(envelope));
        }

        if (Volatile.Read(ref _disposed) != 0)
        {
            return false;
        }

        lock (_sync)
        {
            Interlocked.Increment(ref _receivedCount);
            DateTimeOffset now = _clock();
            PruneIfDue(now);

            if (_options.SuppressSelfEcho
                && !string.IsNullOrEmpty(envelope.Origin)
                && _origins.TryGetValue(envelope.Origin!, out DateTimeOffset originExpiry)
                && originExpiry > now)
            {
                Interlocked.Increment(ref _echoSuppressedCount);
                return false;
            }

            switch (envelope.Op)
            {
                case StreamOp.Resync:
                    if (_pendingResyncSet.Add(envelope.Topic))
                    {
                        _pendingResync.Add(envelope.Topic);
                    }

                    return true;
                case StreamOp.Signal:
                    _pendingSignals.Add(envelope);
                    return true;
                case StreamOp.Upsert:
                case StreamOp.Patch:
                case StreamOp.Delete:
                    return EnqueueKeyed(envelope, now);
                default:
                    return false;
            }
        }
    }

    /// <summary>
    /// Atomically swaps the pending buffers into a <see cref="CoalescedBatch"/>, raises <see cref="OnBatch"/> outside the
    /// state lock when the batch is not empty, and returns the batch.
    /// </summary>
    public CoalescedBatch FlushNow()
    {
        lock (_raiseLock)
        {
            CoalescedBatch batch;
            lock (_sync)
            {
                PruneIfDue(_clock());
                if (_pendingByKey.Count == 0 && _pendingSignals.Count == 0 && _pendingResync.Count == 0)
                {
                    return CoalescedBatch.Empty;
                }

                Dictionary<CompositeKey, StreamEnvelope> keyed = _pendingByKey;
                List<StreamEnvelope> signals = _pendingSignals;
                List<string> resync = _pendingResync;
                _pendingByKey = new Dictionary<CompositeKey, StreamEnvelope>();
                _pendingSignals = new List<StreamEnvelope>();
                _pendingResync = new List<string>();
                _pendingResyncSet = new HashSet<string>(StringComparer.Ordinal);

                var upserts = new List<StreamEnvelope>();
                var patches = new List<StreamEnvelope>();
                var deletes = new List<StreamEnvelope>();
                foreach (StreamEnvelope envelope in keyed.Values)
                {
                    switch (envelope.Op)
                    {
                        case StreamOp.Upsert:
                            upserts.Add(envelope);
                            break;
                        case StreamOp.Patch:
                            patches.Add(envelope);
                            break;
                        default:
                            deletes.Add(envelope);
                            break;
                    }
                }

                batch = new CoalescedBatch(upserts, patches, deletes, signals, resync);
                Interlocked.Increment(ref _flushedBatchCount);
            }

            OnBatch?.Invoke(batch);
            return batch;
        }
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        StopTimer();
    }

    private bool EnqueueKeyed(StreamEnvelope incoming, DateTimeOffset now)
    {
        var key = new CompositeKey(incoming.Topic, incoming.Key ?? string.Empty);
        long version = incoming.Version;

        bool hasTombstone = _tombstones.TryGetValue(key, out Tombstone tombstone);
        if (hasTombstone && tombstone.ExpiresAt <= now)
        {
            // Unified expiry (parity with the TS coalescer): the key may be cleanly re-created after the TTL.
            ExpireTombstone(key);
            hasTombstone = false;
        }

        if (incoming.Op != StreamOp.Delete
            && hasTombstone
            && (version <= tombstone.Version || version == 0))
        {
            Interlocked.Increment(ref _staleDroppedCount);
            return false;
        }

        if (version > 0 && TryGetKnownVersion(key, out long known) && known > 0)
        {
            bool stale = incoming.Op == StreamOp.Delete ? version < known : version <= known;
            if (stale)
            {
                Interlocked.Increment(ref _staleDroppedCount);
                return false;
            }
        }

        if (version > 0)
        {
            SetKnownVersion(key, version);
        }

        if (incoming.Op == StreamOp.Delete)
        {
            _tombstones[key] = new Tombstone(version, now + _options.TombstoneTtl);
        }
        else if (hasTombstone)
        {
            // Re-created by a strictly higher version: the version guard now protects the key, so the tombstone
            // must not purge that newer version when it expires.
            _tombstones.Remove(key);
        }

        if (_pendingByKey.TryGetValue(key, out StreamEnvelope? previous))
        {
            Interlocked.Increment(ref _coalescedCount);
            if (incoming.Op == StreamOp.Patch && previous.Op != StreamOp.Delete)
            {
                string? mergedPayload = TryMergeJsonObjects(previous.PayloadJson, incoming.PayloadJson);
                if (mergedPayload != null)
                {
                    incoming = new StreamEnvelope(
                        incoming.Topic,
                        incoming.Epoch,
                        incoming.Seq,
                        previous.Op,
                        incoming.Key,
                        incoming.Version,
                        incoming.Origin,
                        incoming.TimestampUtc,
                        mergedPayload);
                }
            }
        }

        _pendingByKey[key] = incoming;
        return true;
    }

    private static string? TryMergeJsonObjects(string? baseJson, string? patchJson)
    {
        if (string.IsNullOrWhiteSpace(baseJson) || string.IsNullOrWhiteSpace(patchJson))
        {
            return null;
        }

        string? baseText = baseJson!.Trim();
        string? patchText = patchJson!.Trim();
        if (baseText.Length < 2 || patchText.Length < 2 || baseText[0] != '{' || baseText[baseText.Length - 1] != '}' || patchText[0] != '{' || patchText[patchText.Length - 1] != '}')
        {
            return null;
        }

        var merged = new Dictionary<string, string>(StringComparer.Ordinal);
        if (!TryReadTopLevelObjectMembers(baseText, merged) || !TryReadTopLevelObjectMembers(patchText, merged))
        {
            return null;
        }

        var sb = new System.Text.StringBuilder(baseText.Length + patchText.Length);
        sb.Append('{');
        bool first = true;
        foreach (KeyValuePair<string, string> pair in merged)
        {
            if (!first)
            {
                sb.Append(',');
            }

            first = false;
            sb.Append(pair.Key).Append(':').Append(pair.Value);
        }

        sb.Append('}');
        return sb.ToString();
    }

    private static bool TryReadTopLevelObjectMembers(string json, Dictionary<string, string> target)
    {
        int i = 1;
        int end = json.Length - 1;
        while (i < end)
        {
            while (i < end && char.IsWhiteSpace(json[i])) i++;
            if (i >= end) return true;
            if (json[i] != '"') return false;

            int keyStart = i;
            if (!SkipJsonString(json, ref i)) return false;
            string rawKey = json.Substring(keyStart, i - keyStart);

            while (i < end && char.IsWhiteSpace(json[i])) i++;
            if (i >= end || json[i] != ':') return false;
            i++;
            while (i < end && char.IsWhiteSpace(json[i])) i++;

            int valStart = i;
            if (!SkipJsonValue(json, ref i, end)) return false;
            string rawValue = json.Substring(valStart, i - valStart).Trim();
            target[rawKey] = rawValue;

            while (i < end && char.IsWhiteSpace(json[i])) i++;
            if (i >= end) return true;
            if (json[i] != ',') return false;
            i++;
        }

        return true;
    }

    private static bool SkipJsonString(string json, ref int i)
    {
        i++; // opening quote
        while (i < json.Length)
        {
            char c = json[i++];
            if (c == '\\')
            {
                if (i >= json.Length) return false;
                i++;
            }
            else if (c == '"')
            {
                return true;
            }
        }

        return false;
    }

    private static bool SkipJsonValue(string json, ref int i, int end)
    {
        if (i >= end) return false;
        char c = json[i];
        if (c == '"')
        {
            return SkipJsonString(json, ref i);
        }

        if (c == '{' || c == '[')
        {
            int depth = 0;
            while (i < end)
            {
                char ch = json[i];
                if (ch == '"')
                {
                    if (!SkipJsonString(json, ref i)) return false;
                    continue;
                }

                if (ch == '{' || ch == '[') depth++;
                else if (ch == '}' || ch == ']')
                {
                    depth--;
                    if (depth == 0)
                    {
                        i++;
                        return true;
                    }
                }

                i++;
            }

            return false;
        }

        while (i < end && json[i] != ',' && json[i] != '}') i++;
        return i > 0;
    }

    private void PruneIfDue(DateTimeOffset now)
    {
        if (now < _nextPruneAt)
        {
            return;
        }

        _nextPruneAt = now + PruneInterval;

        if (_tombstones.Count > 0)
        {
            List<CompositeKey>? expired = null;
            foreach (KeyValuePair<CompositeKey, Tombstone> entry in _tombstones)
            {
                if (entry.Value.ExpiresAt <= now)
                {
                    (expired ??= new List<CompositeKey>()).Add(entry.Key);
                }
            }

            if (expired != null)
            {
                foreach (CompositeKey key in expired)
                {
                    ExpireTombstone(key);
                }
            }
        }

        if (_origins.Count > 0)
        {
            List<string>? expired = null;
            foreach (KeyValuePair<string, DateTimeOffset> entry in _origins)
            {
                if (entry.Value <= now)
                {
                    (expired ??= new List<string>()).Add(entry.Key);
                }
            }

            if (expired != null)
            {
                foreach (string origin in expired)
                {
                    _origins.Remove(origin);
                }
            }
        }
    }

    /// <summary>Removes an expired tombstone together with its version entry.</summary>
    private void ExpireTombstone(CompositeKey key)
    {
        _tombstones.Remove(key);
        if (_knownVersions.TryGetValue(key, out LinkedListNode<VersionEntry>? node))
        {
            _knownVersions.Remove(key);
            _versionOrder.Remove(node);
        }
    }

    /// <summary>Reads a tracked version and marks the key as most recently used.</summary>
    private bool TryGetKnownVersion(CompositeKey key, out long version)
    {
        if (_knownVersions.TryGetValue(key, out LinkedListNode<VersionEntry>? node))
        {
            if (!ReferenceEquals(node, _versionOrder.Last))
            {
                _versionOrder.Remove(node);
                _versionOrder.AddLast(node);
            }

            version = node.Value.Version;
            return true;
        }

        version = 0;
        return false;
    }

    /// <summary>Stores a version as most recently used, evicting least recently used keys beyond the bound.</summary>
    private void SetKnownVersion(CompositeKey key, long version)
    {
        if (_knownVersions.TryGetValue(key, out LinkedListNode<VersionEntry>? node))
        {
            node.Value = new VersionEntry(key, version);
            if (!ReferenceEquals(node, _versionOrder.Last))
            {
                _versionOrder.Remove(node);
                _versionOrder.AddLast(node);
            }

            return;
        }

        _knownVersions[key] = _versionOrder.AddLast(new VersionEntry(key, version));
        int max = _options.MaxTrackedKeys;
        while (_knownVersions.Count > max)
        {
            LinkedListNode<VersionEntry> oldest = _versionOrder.First!;
            _versionOrder.RemoveFirst();
            _knownVersions.Remove(oldest.Value.Key);
        }
    }

    private void OnTimerTick(object? state)
    {
        if (Volatile.Read(ref _disposed) != 0 || Interlocked.Exchange(ref _timerBusy, 1) != 0)
        {
            return;
        }

        try
        {
            FlushNow();
        }
        catch (Exception ex)
        {
            Action<Exception>? handler = OnFlushError;
            if (handler != null)
            {
                try
                {
                    handler(ex);
                }
                catch
                {
                    // Never let a timer callback crash the process.
                }
            }
        }
        finally
        {
            Volatile.Write(ref _timerBusy, 0);
        }
    }

    private void ThrowIfDisposed()
    {
        if (Volatile.Read(ref _disposed) != 0)
        {
            throw new ObjectDisposedException(nameof(StreamCoalescingBuffer));
        }
    }

    private readonly struct Tombstone
    {
        public Tombstone(long version, DateTimeOffset expiresAt)
        {
            Version = version;
            ExpiresAt = expiresAt;
        }

        public long Version { get; }

        public DateTimeOffset ExpiresAt { get; }
    }

    private readonly struct VersionEntry
    {
        public VersionEntry(CompositeKey key, long version)
        {
            Key = key;
            Version = version;
        }

        public CompositeKey Key { get; }

        public long Version { get; }
    }

    private readonly struct CompositeKey : IEquatable<CompositeKey>
    {
        public CompositeKey(string topic, string key)
        {
            Topic = topic;
            Key = key;
        }

        public string Topic { get; }

        public string Key { get; }

        public bool Equals(CompositeKey other) =>
            string.Equals(Topic, other.Topic, StringComparison.Ordinal)
            && string.Equals(Key, other.Key, StringComparison.Ordinal);

        public override bool Equals(object? obj) => obj is CompositeKey other && Equals(other);

        public override int GetHashCode()
        {
            unchecked
            {
                return (StringComparer.Ordinal.GetHashCode(Topic) * 397) ^ StringComparer.Ordinal.GetHashCode(Key);
            }
        }
    }
}
