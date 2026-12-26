using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Threading;

namespace StreamFlow.Server;

/// <summary>
/// Allocation-free token bucket: up to <see cref="Capacity"/> tokens, refilled continuously at
/// <see cref="TokensPerSecond"/>. A non-positive refill rate disables the limiter (every acquire succeeds).
/// </summary>
public sealed class TokenBucketRateLimiter
{
    private readonly double _capacity;
    private readonly double _tokensPerSecond;
    private readonly double _tokensPerTick;

    // Mutable struct: must never be readonly or copied.
    private SpinLock _lock = new(enableThreadOwnerTracking: false);
    private double _tokens;
    private long _lastTimestamp;

    /// <param name="capacity">Maximum (burst) number of tokens; the bucket starts full. Must be greater than zero.</param>
    /// <param name="tokensPerSecond">Refill rate. <c>&lt;= 0</c> disables the limiter.</param>
    public TokenBucketRateLimiter(double capacity, double tokensPerSecond)
    {
        if (double.IsNaN(capacity) || capacity <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(capacity), "Capacity must be greater than zero.");
        }

        if (double.IsNaN(tokensPerSecond))
        {
            throw new ArgumentOutOfRangeException(nameof(tokensPerSecond), "Rate must be a number.");
        }

        _capacity = capacity;
        _tokensPerSecond = tokensPerSecond;
        _tokensPerTick = tokensPerSecond > 0 ? tokensPerSecond / Stopwatch.Frequency : 0;
        _tokens = capacity;
        _lastTimestamp = Stopwatch.GetTimestamp();
    }

    /// <summary>Maximum (burst) number of tokens.</summary>
    public double Capacity => _capacity;

    /// <summary>Refill rate in tokens per second.</summary>
    public double TokensPerSecond => _tokensPerSecond;

    /// <summary><see langword="false"/> when the refill rate is non-positive (limiter disabled).</summary>
    public bool IsEnabled => _tokensPerSecond > 0;

    /// <summary>Tokens currently available (after applying elapsed refill).</summary>
    public double AvailableTokens
    {
        get
        {
            if (!IsEnabled)
            {
                return _capacity;
            }

            bool taken = false;
            try
            {
                _lock.Enter(ref taken);
                Refill(Stopwatch.GetTimestamp());
                return _tokens;
            }
            finally
            {
                if (taken)
                {
                    _lock.Exit(useMemoryBarrier: false);
                }
            }
        }
    }

    /// <summary>
    /// Attempts to take <paramref name="tokens"/> tokens. On failure <paramref name="retryAfter"/> is the time until
    /// enough tokens will have been refilled.
    /// </summary>
    public bool TryAcquire(out TimeSpan retryAfter, double tokens = 1.0)
    {
        if (!IsEnabled)
        {
            retryAfter = TimeSpan.Zero;
            return true;
        }

        if (double.IsNaN(tokens) || tokens <= 0)
        {
            retryAfter = TimeSpan.Zero;
            return true;
        }

        long now = Stopwatch.GetTimestamp();
        double deficit;
        bool taken = false;
        try
        {
            _lock.Enter(ref taken);
            Refill(now);
            if (_tokens >= tokens)
            {
                _tokens -= tokens;
                retryAfter = TimeSpan.Zero;
                return true;
            }

            deficit = tokens - _tokens;
        }
        finally
        {
            if (taken)
            {
                _lock.Exit(useMemoryBarrier: false);
            }
        }

        // A request larger than the bucket can never succeed; report the time to refill the whole bucket.
        double seconds = Math.Min(deficit, _capacity) / _tokensPerSecond;
        retryAfter = seconds >= TimeSpan.MaxValue.TotalSeconds ? TimeSpan.MaxValue : TimeSpan.FromTicks((long)Math.Ceiling(seconds * TimeSpan.TicksPerSecond));
        return false;
    }

    private void Refill(long now)
    {
        long elapsed = now - _lastTimestamp;
        if (elapsed <= 0)
        {
            return;
        }

        _lastTimestamp = now;
        double refilled = _tokens + (elapsed * _tokensPerTick);
        _tokens = refilled >= _capacity ? _capacity : refilled;
    }
}

/// <summary>
/// Per-key <see cref="TokenBucketRateLimiter"/> registry (for example per user or per client IP). Idle buckets are pruned
/// opportunistically once the registry grows beyond <see cref="PruneThreshold"/> keys.
/// </summary>
public sealed class KeyedRateLimiter
{
    /// <summary>Number of tracked keys above which full (idle) buckets are pruned.</summary>
    public const int PruneThreshold = 10_000;

    private static readonly long s_pruneIntervalTicks = Stopwatch.Frequency; // at most one prune sweep per second

    private readonly ConcurrentDictionary<string, TokenBucketRateLimiter> _buckets = new(StringComparer.Ordinal);
    private readonly double _capacity;
    private readonly double _tokensPerSecond;
    private int _count;
    private int _pruning;
    private long _lastPruneTimestamp;

    /// <param name="capacity">Burst size per key. Must be greater than zero.</param>
    /// <param name="tokensPerSecond">Refill rate per key. <c>&lt;= 0</c> disables the limiter.</param>
    public KeyedRateLimiter(double capacity, double tokensPerSecond)
    {
        if (double.IsNaN(capacity) || capacity <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(capacity), "Capacity must be greater than zero.");
        }

        _capacity = capacity;
        _tokensPerSecond = double.IsNaN(tokensPerSecond) ? 0 : tokensPerSecond;
    }

    /// <summary><see langword="false"/> when the refill rate is non-positive (limiter disabled).</summary>
    public bool IsEnabled => _tokensPerSecond > 0;

    /// <summary>Approximate number of tracked keys.</summary>
    public int Count => Volatile.Read(ref _count);

    /// <summary>
    /// Attempts to take one token from <paramref name="key"/>'s bucket. Always succeeds when the limiter is disabled.
    /// </summary>
    public bool TryAcquire(string key, out TimeSpan retryAfter)
    {
        ArgumentNullException.ThrowIfNull(key);
        if (!IsEnabled)
        {
            retryAfter = TimeSpan.Zero;
            return true;
        }

        if (!_buckets.TryGetValue(key, out TokenBucketRateLimiter? bucket))
        {
            if (Volatile.Read(ref _count) > PruneThreshold)
            {
                long now = Stopwatch.GetTimestamp();
                long last = Volatile.Read(ref _lastPruneTimestamp);
                if (now - last >= s_pruneIntervalTicks
                    && Interlocked.CompareExchange(ref _lastPruneTimestamp, now, last) == last)
                {
                    PruneIdle();
                }
            }

            var created = new TokenBucketRateLimiter(_capacity, _tokensPerSecond);
            if (_buckets.TryAdd(key, created))
            {
                Interlocked.Increment(ref _count);
                bucket = created;
            }
            else
            {
                bucket = _buckets.GetOrAdd(key, created);
            }
        }

        return bucket.TryAcquire(out retryAfter);
    }

    /// <summary>Removes buckets that are full (no recent activity). Returns the number removed.</summary>
    public int PruneIdle()
    {
        if (Interlocked.CompareExchange(ref _pruning, 1, 0) != 0)
        {
            return 0;
        }

        try
        {
            int removed = 0;
            foreach (KeyValuePair<string, TokenBucketRateLimiter> entry in _buckets)
            {
                if (entry.Value.AvailableTokens >= _capacity && _buckets.TryRemove(entry))
                {
                    Interlocked.Decrement(ref _count);
                    removed++;
                }
            }

            return removed;
        }
        finally
        {
            Volatile.Write(ref _pruning, 0);
        }
    }
}
