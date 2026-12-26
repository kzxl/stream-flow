using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using StreamFlow.Abstractions;
using StreamFlow.Server;
using StreamFlow.UnitTests.Infrastructure;
using Xunit;

namespace StreamFlow.UnitTests.Server;

public sealed class InMemoryStreamTicketStoreTests
{
    private static readonly DateTimeOffset Start = new(2026, 6, 1, 12, 0, 0, TimeSpan.Zero);

    [Fact]
    public async Task Ticket_IsSingleUse()
    {
        var store = new InMemoryStreamTicketStore(new StreamFlowServerOptions());
        var auth = new StreamAuthContext("alice", isAuthenticated: true);

        StreamTicket ticket = await store.IssueAsync(auth);

        StreamAuthContext? first = await store.RedeemAsync(ticket.Ticket);
        StreamAuthContext? second = await store.RedeemAsync(ticket.Ticket);

        Assert.Same(auth, first);
        Assert.Null(second);
        Assert.Equal(0, store.Count);
    }

    [Fact]
    public async Task Tickets_AreUniqueUrlSafe256BitValues()
    {
        var store = new InMemoryStreamTicketStore(new StreamFlowServerOptions());
        var seen = new HashSet<string>(StringComparer.Ordinal);

        for (int i = 0; i < 200; i++)
        {
            StreamTicket ticket = await store.IssueAsync(new StreamAuthContext("u", true));
            Assert.Equal(43, ticket.Ticket.Length); // 32 bytes -> 43 base64url chars without padding
            Assert.DoesNotContain('+', ticket.Ticket);
            Assert.DoesNotContain('/', ticket.Ticket);
            Assert.DoesNotContain('=', ticket.Ticket);
            Assert.True(seen.Add(ticket.Ticket));
        }
    }

    [Fact]
    public async Task ExpiredTicket_IsRejected()
    {
        var time = new ManualTimeProvider(Start);
        var store = new InMemoryStreamTicketStore(new StreamFlowServerOptions { TicketTtl = TimeSpan.FromSeconds(30) }, time);

        StreamTicket ticket = await store.IssueAsync(new StreamAuthContext("alice", true));
        Assert.Equal(Start.AddSeconds(30), ticket.ExpiresAtUtc);

        time.Advance(TimeSpan.FromSeconds(30));

        Assert.Null(await store.RedeemAsync(ticket.Ticket));
    }

    [Fact]
    public async Task TicketJustBeforeExpiry_IsAccepted()
    {
        var time = new ManualTimeProvider(Start);
        var store = new InMemoryStreamTicketStore(new StreamFlowServerOptions { TicketTtl = TimeSpan.FromSeconds(30) }, time);

        StreamTicket ticket = await store.IssueAsync(new StreamAuthContext("alice", true));
        time.Advance(TimeSpan.FromSeconds(29.999));

        StreamAuthContext? redeemed = await store.RedeemAsync(ticket.Ticket);
        Assert.NotNull(redeemed);
        Assert.Equal("alice", redeemed!.UserId);
    }

    [Theory]
    [InlineData("")]
    [InlineData("unknown-ticket")]
    [InlineData("AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA")]
    public async Task UnknownOrEmptyTicket_IsRejected(string ticket)
    {
        var store = new InMemoryStreamTicketStore(new StreamFlowServerOptions());
        await store.IssueAsync(new StreamAuthContext("alice", true));

        Assert.Null(await store.RedeemAsync(ticket));
        Assert.Null(await store.RedeemAsync(null!));
        Assert.Null(await store.RedeemAsync(new string('a', 129)));
        Assert.Equal(1, store.Count);
    }

    [Fact]
    public async Task PruneExpired_RemovesOnlyExpiredTickets()
    {
        var time = new ManualTimeProvider(Start);
        var store = new InMemoryStreamTicketStore(new StreamFlowServerOptions { TicketTtl = TimeSpan.FromSeconds(10) }, time);

        await store.IssueAsync(new StreamAuthContext("a", true));
        time.Advance(TimeSpan.FromSeconds(5));
        StreamTicket fresh = await store.IssueAsync(new StreamAuthContext("b", true));
        time.Advance(TimeSpan.FromSeconds(6));

        Assert.Equal(1, store.PruneExpired());
        Assert.Equal(1, store.Count);
        Assert.NotNull(await store.RedeemAsync(fresh.Ticket));
    }
}
