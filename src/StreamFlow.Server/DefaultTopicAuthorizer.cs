using System;
using System.Threading;
using System.Threading.Tasks;
using StreamFlow.Abstractions;

namespace StreamFlow.Server;

/// <summary>
/// Allows any authenticated caller to subscribe to any topic, or anyone when <see cref="StreamFlowServerOptions.AllowAnonymous"/> is set.
/// Replace it with an application-specific <see cref="ITopicAuthorizer"/> for per-topic rules.
/// </summary>
public sealed class DefaultTopicAuthorizer : ITopicAuthorizer
{
    private readonly bool _allowAnonymous;

    public DefaultTopicAuthorizer(StreamFlowServerOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        _allowAnonymous = options.AllowAnonymous;
    }

    /// <inheritdoc />
    public Task<bool> CanSubscribeAsync(StreamAuthContext context, string topic, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(context);
        return Task.FromResult(_allowAnonymous || context.IsAuthenticated);
    }
}
