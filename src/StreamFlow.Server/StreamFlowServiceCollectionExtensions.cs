using System;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Options;
using StreamFlow.Abstractions;

namespace StreamFlow.Server;

/// <summary>
/// DI registration for the StreamFlow server.
/// </summary>
public static class StreamFlowServiceCollectionExtensions
{
    /// <summary>
    /// Registers the StreamFlow broker and its default collaborators as singletons.
    /// Existing registrations of <see cref="ITopicAuthorizer"/>, <see cref="IStreamTicketStore"/>,
    /// <see cref="IStreamSerializer"/> and <see cref="IStreamWakeSignal"/> are preserved.
    /// </summary>
    public static IServiceCollection AddStreamFlow(this IServiceCollection services, Action<StreamFlowServerOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(services);

        OptionsBuilder<StreamFlowServerOptions> optionsBuilder = services.AddOptions<StreamFlowServerOptions>();
        if (configure is not null)
        {
            optionsBuilder.Configure(configure);
        }

        services.TryAddSingleton(static sp =>
        {
            StreamFlowServerOptions options = sp.GetRequiredService<IOptions<StreamFlowServerOptions>>().Value;
            options.Validate();
            return options;
        });
        services.TryAddSingleton<StreamFlowMetrics>();
        services.TryAddSingleton<IStreamSerializer, SseFrameSerializer>();
        services.TryAddSingleton<ITopicAuthorizer>(static sp => new DefaultTopicAuthorizer(sp.GetRequiredService<StreamFlowServerOptions>()));
        services.TryAddSingleton<IStreamTicketStore>(static sp => new InMemoryStreamTicketStore(sp.GetRequiredService<StreamFlowServerOptions>()));
        services.TryAddSingleton<IStreamWakeSignal, StreamWakeSignal>();
        services.TryAddSingleton(static sp => new StreamBroker(
            sp.GetRequiredService<StreamFlowServerOptions>(),
            sp.GetRequiredService<IStreamSerializer>(),
            sp.GetRequiredService<ITopicAuthorizer>(),
            sp.GetRequiredService<StreamFlowMetrics>()));
        services.TryAddSingleton<IStreamPublisher>(static sp => sp.GetRequiredService<StreamBroker>());

        return services;
    }
}
