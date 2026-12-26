using System;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using StreamFlow.Server;

namespace StreamFlow.Backplane.SqlServer;

/// <summary>
/// Hosts the SQL Server backplane: optionally creates the schema, then pumps rows into the local <see cref="StreamBroker"/>.
/// </summary>
public sealed partial class SqlStreamBackplaneHostedService : BackgroundService
{
    private readonly SqlServerStreamBackplane _backplane;
    private readonly ISqlStreamEventStore _store;
    private readonly StreamBroker _broker;
    private readonly SqlServerBackplaneOptions _options;
    private readonly ILogger _logger;

    public SqlStreamBackplaneHostedService(
        SqlServerStreamBackplane backplane,
        ISqlStreamEventStore store,
        StreamBroker broker,
        SqlServerBackplaneOptions options,
        ILogger<SqlStreamBackplaneHostedService>? logger = null)
    {
        ArgumentNullException.ThrowIfNull(backplane);
        ArgumentNullException.ThrowIfNull(store);
        ArgumentNullException.ThrowIfNull(broker);
        ArgumentNullException.ThrowIfNull(options);

        _backplane = backplane;
        _store = store;
        _broker = broker;
        _options = options;
        _logger = (ILogger?)logger ?? NullLogger.Instance;
    }

    /// <inheritdoc />
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        if (_options.AutoCreateSchema)
        {
            try
            {
                await _store.EnsureSchemaAsync(stoppingToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (!stoppingToken.IsCancellationRequested)
            {
                LogSchemaFailed(ex);
                throw;
            }
        }

        // Deliver into the local broker directly (never through IStreamPublisher, which could route back to the backplane).
        await _backplane.StartAsync((request, ct) => _broker.PublishAsync(request, ct), stoppingToken).ConfigureAwait(false);

        try
        {
            await Task.Delay(Timeout.Infinite, stoppingToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            // Host shutting down.
        }
    }

    /// <inheritdoc />
    public override async Task StopAsync(CancellationToken cancellationToken)
    {
        await _backplane.StopAsync(cancellationToken).ConfigureAwait(false);
        await base.StopAsync(cancellationToken).ConfigureAwait(false);
    }

    [LoggerMessage(EventId = 100, Level = LogLevel.Error, Message = "StreamFlow SQL backplane failed to ensure the event table schema.")]
    private partial void LogSchemaFailed(Exception ex);
}
