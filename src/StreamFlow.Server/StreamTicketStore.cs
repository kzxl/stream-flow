using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Security.Cryptography;
using System.Threading;
using System.Threading.Tasks;
using StreamFlow.Abstractions;

namespace StreamFlow.Server;

/// <summary>
/// A single-use stream ticket.
/// </summary>
public sealed record StreamTicket(string Ticket, DateTimeOffset ExpiresAtUtc);

/// <summary>
/// Issues and redeems short-lived, single-use tickets that let browser <c>EventSource</c> clients authenticate via query string.
/// </summary>
public interface IStreamTicketStore
{
    ValueTask<StreamTicket> IssueAsync(StreamAuthContext context, CancellationToken ct = default);

    /// <summary>Atomically consumes a ticket. Returns <see langword="null"/> when unknown, already used, or expired.</summary>
    ValueTask<StreamAuthContext?> RedeemAsync(string ticket, CancellationToken ct = default);
}

/// <summary>
/// Single-node, in-memory ticket store using 256-bit CSPRNG base64url tickets.
/// </summary>
public sealed class InMemoryStreamTicketStore : IStreamTicketStore
{
    private const int PruneEveryIssues = 64;
    private const int MaxTicketLength = 128;

    private readonly ConcurrentDictionary<string, Entry> _tickets = new(StringComparer.Ordinal);
    private readonly TimeSpan _ttl;
    private readonly TimeProvider _time;
    private int _issuedSincePrune;
    private long _lastPruneTicks;

    public InMemoryStreamTicketStore(StreamFlowServerOptions options)
        : this(options, null)
    {
    }

    public InMemoryStreamTicketStore(StreamFlowServerOptions options, TimeProvider? timeProvider)
    {
        ArgumentNullException.ThrowIfNull(options);
        options.Validate();
        _ttl = options.TicketTtl;
        _time = timeProvider ?? TimeProvider.System;
        _lastPruneTicks = _time.GetUtcNow().UtcTicks;
    }

    /// <summary>Number of outstanding (possibly expired, not yet pruned) tickets.</summary>
    public int Count => _tickets.Count;

    /// <inheritdoc />
    public ValueTask<StreamTicket> IssueAsync(StreamAuthContext context, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(context);
        ct.ThrowIfCancellationRequested();

        DateTimeOffset now = _time.GetUtcNow();
        PruneIfDue(now);

        DateTimeOffset expires = now + _ttl;
        while (true)
        {
            string ticket = NewTicket();
            if (_tickets.TryAdd(ticket, new Entry(context, expires)))
            {
                return new ValueTask<StreamTicket>(new StreamTicket(ticket, expires));
            }
        }
    }

    /// <inheritdoc />
    public ValueTask<StreamAuthContext?> RedeemAsync(string ticket, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        if (string.IsNullOrEmpty(ticket) || ticket.Length > MaxTicketLength)
        {
            return new ValueTask<StreamAuthContext?>((StreamAuthContext?)null);
        }

        if (!_tickets.TryRemove(ticket, out Entry? entry))
        {
            return new ValueTask<StreamAuthContext?>((StreamAuthContext?)null);
        }

        StreamAuthContext? result = _time.GetUtcNow() < entry.ExpiresAtUtc ? entry.Context : null;
        return new ValueTask<StreamAuthContext?>(result);
    }

    /// <summary>Removes all expired tickets.</summary>
    public int PruneExpired()
    {
        DateTimeOffset now = _time.GetUtcNow();
        Interlocked.Exchange(ref _lastPruneTicks, now.UtcTicks);
        int removed = 0;
        foreach (KeyValuePair<string, Entry> pair in _tickets)
        {
            if (pair.Value.ExpiresAtUtc <= now && _tickets.TryRemove(pair.Key, out _))
            {
                removed++;
            }
        }

        return removed;
    }

    private void PruneIfDue(DateTimeOffset now)
    {
        bool countDue = Interlocked.Increment(ref _issuedSincePrune) >= PruneEveryIssues;
        bool timeDue = now.UtcTicks - Interlocked.Read(ref _lastPruneTicks) >= _ttl.Ticks;
        if (countDue || timeDue)
        {
            Interlocked.Exchange(ref _issuedSincePrune, 0);
            PruneExpired();
        }
    }

    private static string NewTicket()
    {
        byte[] bytes = RandomNumberGenerator.GetBytes(32);
        return Convert.ToBase64String(bytes).TrimEnd('=').Replace('+', '-').Replace('/', '_');
    }

    private sealed record Entry(StreamAuthContext Context, DateTimeOffset ExpiresAtUtc);
}
