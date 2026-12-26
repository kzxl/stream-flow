using System;
using System.Collections.Generic;
using StreamFlow.Abstractions;

namespace StreamFlow.Client;

/// <summary>
/// Payload of the SSE <c>connected</c> event: <c>{ "connId": "...", "heartbeatMs": 15000 }</c>.
/// </summary>
/// <param name="ConnId">Server-assigned connection identifier used by session-scoped endpoints.</param>
/// <param name="HeartbeatMs">Server heartbeat interval in milliseconds; <c>0</c> when not advertised.</param>
public sealed record ConnectedHandshake(string ConnId, int HeartbeatMs);

/// <summary>
/// Short-lived stream ticket response: <c>{ "ticket": "...", "expiresAtUtc": "..." }</c>.
/// </summary>
/// <param name="Ticket">Opaque single-use ticket.</param>
/// <param name="ExpiresAtUtc">Ticket expiry instant (UTC).</param>
public sealed record TicketResponse(string Ticket, DateTimeOffset ExpiresAtUtc);

/// <summary>
/// Response body of <c>POST {prefix}/sessions/{connId}/subs</c>: <c>{ "results": [ ... ] }</c>.
/// </summary>
/// <param name="Results">Per-topic subscription outcomes.</param>
public sealed record SubscribeResponse(IReadOnlyList<TopicSubscribeResult> Results);
