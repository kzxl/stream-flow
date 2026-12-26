using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

namespace StreamFlow.Abstractions;

/// <summary>
/// Authenticated identity context passed to topic-level authorizers.
/// </summary>
public sealed class StreamAuthContext
{
    public static readonly IReadOnlyDictionary<string, string> EmptyClaims =
        new Dictionary<string, string>(StringComparer.Ordinal);

    public StreamAuthContext(
        string userId,
        bool isAuthenticated,
        IReadOnlyDictionary<string, string>? claims = null)
    {
        UserId = userId ?? string.Empty;
        IsAuthenticated = isAuthenticated;
        Claims = claims ?? EmptyClaims;
    }

    public string UserId { get; }

    public bool IsAuthenticated { get; }

    public IReadOnlyDictionary<string, string> Claims { get; }
}

/// <summary>
/// Topic-level authorization contract. Field-level filtering is intentionally omitted to preserve shared-byte fanout.
/// </summary>
public interface ITopicAuthorizer
{
    Task<bool> CanSubscribeAsync(StreamAuthContext context, string topic, CancellationToken ct = default);
}

/// <summary>
/// Publishes change-feed events to the broker.
/// </summary>
public interface IStreamPublisher
{
    Task<StreamEnvelope> PublishAsync(StreamPublishRequest request, CancellationToken ct = default);
}

/// <summary>
/// Transport seam allowing future transports (WebSocket, WebTransport/HTTP3) alongside v0.1 SSE.
/// </summary>
public interface IStreamTransport
{
    string Name { get; }

    Task WriteFrameAsync(ArraySegment<byte> encodedFrame, CancellationToken ct = default);
}

/// <summary>
/// Wire serializer seam allowing future binary formats (MessagePack) alongside v0.1 UTF-8 JSON SSE frames.
/// </summary>
public interface IStreamSerializer
{
    string ContentType { get; }

    byte[] SerializeSseFrame(StreamEnvelope envelope);

    StreamEnvelope DeserializeEnvelope(string json);
}

/// <summary>
/// Multi-node backplane seam allowing SQL Server 2012+ in v0.1 and Redis/NATS in v0.2+.
/// </summary>
public interface IStreamBackplane
{
    Task PublishAsync(StreamPublishRequest request, CancellationToken ct = default);

    Task StartAsync(Func<StreamPublishRequest, CancellationToken, Task> onMessage, CancellationToken ct = default);

    Task StopAsync(CancellationToken ct = default);
}

/// <summary>
/// Coalesced wake-up signal compatible in shape with <c>OutboxFlow.IOutboxSignal</c>.
/// </summary>
public interface IStreamWakeSignal
{
    void Notify();

    Task<bool> WaitAsync(TimeSpan timeout, CancellationToken ct = default);
}
