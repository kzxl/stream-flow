using System;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Security.Claims;
using System.Text;
using System.Text.Json;
using System.Threading.Tasks;
using StreamFlow.Abstractions;
using StreamFlow.Client;
using StreamFlow.Server;
using StreamFlow.UnitTests.Infrastructure;
using Xunit;

namespace StreamFlow.UnitTests.Server;

public sealed class EndpointIntegrationTests
{
    [Fact]
    public async Task Ticket_Unauthenticated_Returns401WhenAnonymousDisallowed()
    {
        await using StreamFlowTestHost host = await StreamFlowTestHost.StartAsync();
        using HttpClient client = host.CreateClient();

        using HttpResponseMessage response = await client.PostAsync("/rt/ticket", null);

        Assert.Equal(HttpStatusCode.Unauthorized, response.StatusCode);
    }

    [Fact]
    public async Task Ticket_Unauthenticated_IssuedWhenAnonymousAllowed()
    {
        await using StreamFlowTestHost host = await StreamFlowTestHost.StartAsync(o => o.AllowAnonymous = true);
        using HttpClient client = host.CreateClient();

        using HttpResponseMessage response = await client.PostAsync("/rt/ticket", null);

        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        Assert.False(string.IsNullOrEmpty(await ReadTicketAsync(response)));
    }

    [Theory]
    [InlineData(ClaimTypes.NameIdentifier, "user-nameid")]
    [InlineData("sub", "user-sub")]
    [InlineData("oid", "user-oid")]
    [InlineData("name", "user-name")]
    public async Task Ticket_Authenticated_IssuesTicketBoundToResolvedUserId(string claimType, string userId)
    {
        await using StreamFlowTestHost host = await StreamFlowTestHost.StartAsync();
        using HttpClient client = host.CreateClient();

        using var request = new HttpRequestMessage(HttpMethod.Post, "/rt/ticket");
        request.Headers.Add(StreamFlowTestHost.ClaimHeader, claimType + "=" + userId);
        using HttpResponseMessage response = await client.SendAsync(request);

        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        Assert.Equal("no-store", response.Headers.CacheControl?.ToString());
        string ticket = await ReadTicketAsync(response);

        var store = (IStreamTicketStore)host.Services.GetService(typeof(IStreamTicketStore))!;
        StreamAuthContext? auth = await store.RedeemAsync(ticket);
        Assert.NotNull(auth);
        Assert.True(auth!.IsAuthenticated);
        Assert.Equal(userId, auth.UserId);
        Assert.NotEqual("anonymous", auth.UserId);
    }

    [Fact]
    public async Task Ticket_AuthenticatedWithoutAnyIdentifier_Returns401NeverAnonymous()
    {
        await using StreamFlowTestHost host = await StreamFlowTestHost.StartAsync(o => o.AllowAnonymous = true);
        using HttpClient client = host.CreateClient();

        using var request = new HttpRequestMessage(HttpMethod.Post, "/rt/ticket");
        request.Headers.Add(StreamFlowTestHost.ClaimHeader, "none");
        using HttpResponseMessage response = await client.SendAsync(request);

        Assert.Equal(HttpStatusCode.Unauthorized, response.StatusCode);
    }

    [Fact]
    public void ExtractAuthContext_ClaimPrecedenceAndAnonymousHandling()
    {
        var principal = new ClaimsPrincipal(new ClaimsIdentity(
            new[] { new Claim("oid", "o-1"), new Claim("sub", "s-1"), new Claim(ClaimTypes.Name, "n-1") },
            "Test"));
        StreamAuthContext? auth = StreamFlowEndpointRouteBuilderExtensions.ExtractAuthContext(principal);
        Assert.Equal("s-1", auth!.UserId);
        Assert.Equal("o-1", auth.Claims["oid"]);

        StreamAuthContext? anonymous = StreamFlowEndpointRouteBuilderExtensions.ExtractAuthContext(new ClaimsPrincipal(new ClaimsIdentity()));
        Assert.False(anonymous!.IsAuthenticated);
        Assert.Equal("anonymous", anonymous.UserId);

        Assert.False(StreamFlowEndpointRouteBuilderExtensions.ExtractAuthContext(null)!.IsAuthenticated);
        Assert.Null(StreamFlowEndpointRouteBuilderExtensions.ExtractAuthContext(new ClaimsPrincipal(new ClaimsIdentity("Test"))));
    }

    [Fact]
    public async Task Stream_InvalidTicket_Returns401()
    {
        await using StreamFlowTestHost host = await StreamFlowTestHost.StartAsync();
        using HttpClient client = host.CreateClient();

        using HttpResponseMessage response = await client.GetAsync("/rt/stream?ticket=bogus", HttpCompletionOption.ResponseHeadersRead);

        Assert.Equal(HttpStatusCode.Unauthorized, response.StatusCode);
        Assert.Equal(0, host.Broker.SessionCount);
    }

    [Fact]
    public async Task Stream_Unauthenticated_Returns401()
    {
        await using StreamFlowTestHost host = await StreamFlowTestHost.StartAsync();
        using HttpClient client = host.CreateClient();

        using HttpResponseMessage response = await client.GetAsync("/rt/stream", HttpCompletionOption.ResponseHeadersRead);

        Assert.Equal(HttpStatusCode.Unauthorized, response.StatusCode);
    }

    [Fact]
    public async Task Stream_ValidTicket_OpensWithProxySafeHeaders_AndTicketCannotBeReused()
    {
        await using StreamFlowTestHost host = await StreamFlowTestHost.StartAsync();
        using HttpClient authed = host.CreateClient("alice");
        using HttpClient anonymous = host.CreateClient();

        using HttpResponseMessage ticketResponse = await authed.PostAsync("/rt/ticket", null);
        string ticket = await ReadTicketAsync(ticketResponse);
        string url = "/rt/stream?ticket=" + Uri.EscapeDataString(ticket);

        using (HttpResponseMessage stream = await anonymous.GetAsync(url, HttpCompletionOption.ResponseHeadersRead))
        {
            Assert.Equal(HttpStatusCode.OK, stream.StatusCode);
            Assert.Equal("text/event-stream; charset=utf-8", stream.Content.Headers.ContentType?.ToString());
            Assert.True(stream.Headers.CacheControl?.NoCache);
            Assert.True(stream.Headers.CacheControl?.NoTransform);
            Assert.Equal("no", Assert.Single(stream.Headers.GetValues("X-Accel-Buffering")));

            await using Stream body = await stream.Content.ReadAsStreamAsync();
            string text = await TestWait.ReadUntilAsync(body, "\n\n");
            Assert.StartsWith("event: connected\ndata: {\"connId\":\"", text, StringComparison.Ordinal);
            Assert.Contains("\"heartbeatMs\":15000}", text, StringComparison.Ordinal);
            Assert.Equal(1, host.Broker.SessionCount);
        }

        await TestWait.UntilAsync(() => host.Broker.SessionCount == 0, "session removed after client disconnect");

        using HttpResponseMessage reused = await anonymous.GetAsync(url, HttpCompletionOption.ResponseHeadersRead);
        Assert.Equal(HttpStatusCode.Unauthorized, reused.StatusCode);
    }

    [Fact]
    public async Task Stream_InvalidCursorQuery_Returns400()
    {
        await using StreamFlowTestHost host = await StreamFlowTestHost.StartAsync();
        using HttpClient client = host.CreateClient("alice");

        using HttpResponseMessage response = await client.GetAsync("/rt/stream?cursors=garbage", HttpCompletionOption.ResponseHeadersRead);

        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
    }

    [Fact]
    public async Task Subs_OwnershipEnforced_403ForOtherUser_404ForUnknown_200ForOwner()
    {
        await using StreamFlowTestHost host = await StreamFlowTestHost.StartAsync();
        using HttpClient alice = host.CreateClient("alice");
        using HttpClient bob = host.CreateClient("bob");

        using HttpResponseMessage stream = await alice.GetAsync("/rt/stream", HttpCompletionOption.ResponseHeadersRead);
        await using Stream body = await stream.Content.ReadAsStreamAsync();
        string connId = ParseConnId(await TestWait.ReadUntilAsync(body, "\n\n"));

        const string Body = "{\"add\":[\"orders\"]}";

        using HttpResponseMessage forbidden = await bob.PostAsync($"/rt/sessions/{connId}/subs", Json(Body));
        Assert.Equal(HttpStatusCode.Forbidden, forbidden.StatusCode);

        using HttpResponseMessage notFound = await alice.PostAsync("/rt/sessions/does-not-exist/subs", Json(Body));
        Assert.Equal(HttpStatusCode.NotFound, notFound.StatusCode);

        using HttpResponseMessage anonymous = await host.CreateClient().PostAsync($"/rt/sessions/{connId}/subs", Json(Body));
        Assert.Equal(HttpStatusCode.Unauthorized, anonymous.StatusCode);

        using HttpResponseMessage badJson = await alice.PostAsync($"/rt/sessions/{connId}/subs", Json("{not json"));
        Assert.Equal(HttpStatusCode.BadRequest, badJson.StatusCode);

        await host.Broker.PublishAsync(new StreamPublishRequest("orders", StreamOp.Signal));
        StreamCursor cursor = host.Broker.GetTopicCursor("orders");

        using HttpResponseMessage ok = await alice.PostAsync($"/rt/sessions/{connId}/subs", Json(Body));
        Assert.Equal(HttpStatusCode.OK, ok.StatusCode);

        string json = await ok.Content.ReadAsStringAsync();
        using (JsonDocument doc = JsonDocument.Parse(json))
        {
            JsonElement result = doc.RootElement.GetProperty("results").EnumerateArray().Single();
            Assert.Equal("orders", result.GetProperty("topic").GetString());
            Assert.Equal(cursor.Epoch, result.GetProperty("epoch").GetString());
            Assert.Equal(1, result.GetProperty("seq").GetInt64());
            Assert.True(result.GetProperty("allowed").GetBoolean());
        }

        // The client-side parser understands the server response (wire compatibility).
        SubscribeResponse parsed = MinimalEnvelopeJson.ParseSubscribeResponse(json);
        TopicSubscribeResult clientResult = Assert.Single(parsed.Results);
        Assert.Equal(cursor.Epoch, clientResult.Epoch);
        Assert.Equal(1, clientResult.Seq);
        Assert.True(clientResult.Allowed);

        // A live event now flows down the owner's stream.
        await host.Broker.PublishAsync(new StreamPublishRequest("orders", StreamOp.Upsert, "k1", 2, payloadJson: "{\"v\":2}"));
        string live = await TestWait.ReadUntilAsync(body, "\"payload\":{\"v\":2}}\n\n");
        Assert.Contains("id: " + cursor.Epoch + ":2\nevent: upsert\n", live, StringComparison.Ordinal);
    }

    private static StringContent Json(string body) => new(body, Encoding.UTF8, "application/json");

    private static async Task<string> ReadTicketAsync(HttpResponseMessage response)
    {
        response.EnsureSuccessStatusCode();
        using JsonDocument doc = JsonDocument.Parse(await response.Content.ReadAsStringAsync());
        Assert.True(doc.RootElement.TryGetProperty("expiresAtUtc", out _));
        return doc.RootElement.GetProperty("ticket").GetString()!;
    }

    internal static string ParseConnId(string connectedFrame)
    {
        int dataStart = connectedFrame.IndexOf("data: ", StringComparison.Ordinal) + "data: ".Length;
        int dataEnd = connectedFrame.IndexOf('\n', dataStart);
        return MinimalEnvelopeJson.ParseConnectedHandshake(connectedFrame.Substring(dataStart, dataEnd - dataStart)).ConnId;
    }
}
