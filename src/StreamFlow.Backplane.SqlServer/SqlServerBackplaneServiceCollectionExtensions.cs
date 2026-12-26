using System;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using StreamFlow.Abstractions;
using StreamFlow.Server;

namespace StreamFlow.Backplane.SqlServer;

/// <summary>
/// DI registration for the SQL Server backplane.
/// </summary>
public static class SqlServerBackplaneServiceCollectionExtensions
{
    /// <summary>
    /// Registers the SQL Server event store, backplane, and hosted poller. Also calls <c>AddStreamFlow()</c> (idempotent).
    /// </summary>
    /// <remarks>
    /// Publish through <see cref="IStreamBackplane"/> or <see cref="ISqlStreamEventStore"/> <c>AppendAsync(connection, transaction, ...)</c>
    /// (inside your business transaction) so every node receives the event in <c>RowVer</c> order.
    /// </remarks>
    public static IServiceCollection AddStreamFlowSqlServerBackplane(this IServiceCollection services, Action<SqlServerBackplaneOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);

        services.AddStreamFlow();
        services.AddOptions<SqlServerBackplaneOptions>().Configure(configure);

        services.TryAddSingleton(static sp =>
        {
            SqlServerBackplaneOptions options = sp.GetRequiredService<IOptions<SqlServerBackplaneOptions>>().Value;
            options.Validate();
            return options;
        });
        services.TryAddSingleton<ISqlStreamEventStore>(static sp => new SqlServerStreamEventStore(
            sp.GetRequiredService<SqlServerBackplaneOptions>(),
            sp.GetRequiredService<IStreamWakeSignal>()));
        services.TryAddSingleton(static sp => new SqlServerStreamBackplane(
            sp.GetRequiredService<SqlServerBackplaneOptions>(),
            sp.GetRequiredService<ISqlStreamEventStore>(),
            sp.GetRequiredService<IStreamWakeSignal>(),
            sp.GetService<ILogger<SqlServerStreamBackplane>>()));
        services.TryAddSingleton<IStreamBackplane>(static sp => sp.GetRequiredService<SqlServerStreamBackplane>());
        services.AddHostedService(static sp => new SqlStreamBackplaneHostedService(
            sp.GetRequiredService<SqlServerStreamBackplane>(),
            sp.GetRequiredService<ISqlStreamEventStore>(),
            sp.GetRequiredService<StreamBroker>(),
            sp.GetRequiredService<SqlServerBackplaneOptions>(),
            sp.GetService<ILogger<SqlStreamBackplaneHostedService>>()));

        return services;
    }
}
