using System;
using System.Collections.Generic;
using System.Data;
using System.Data.Common;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;
using StreamFlow.Abstractions;

namespace StreamFlow.Backplane.SqlServer;

/// <summary>
/// Durable event log used by the SQL Server backplane.
/// </summary>
public interface ISqlStreamEventStore
{
    /// <summary>Creates the schema, table, and index when missing (idempotent).</summary>
    Task EnsureSchemaAsync(CancellationToken ct = default);

    /// <summary>
    /// Appends an event on the caller's connection, optionally inside the caller's business transaction.
    /// When <paramref name="transaction"/> is <see langword="null"/> the wake signal fires immediately; otherwise call
    /// <see cref="NotifyPublished"/> after committing.
    /// </summary>
    /// <returns>The new <c>EventId</c>.</returns>
    Task<long> AppendAsync(DbConnection connection, DbTransaction? transaction, StreamPublishRequest request, CancellationToken ct = default);

    /// <summary>Appends an event on a store-owned connection and fires the wake signal.</summary>
    Task<long> AppendAsync(StreamPublishRequest request, CancellationToken ct = default);

    /// <summary>Wakes the local poller (call after committing a transaction that appended events).</summary>
    void NotifyPublished();

    /// <summary>Reads committed rows with <c>RowVer &gt; lastRowVer</c> below <c>MIN_ACTIVE_ROWVERSION()</c>, ascending by <c>RowVer</c>.</summary>
    Task<IReadOnlyList<SqlStreamEventRow>> ReadAfterAsync(byte[] lastRowVer, int batchSize, CancellationToken ct = default);

    /// <summary>Returns the highest <c>RowVer</c> that can no longer be preceded by an uncommitted row.</summary>
    Task<byte[]> GetSafeWatermarkAsync(CancellationToken ct = default);

    /// <summary>Deletes up to <paramref name="batchSize"/> rows created before <paramref name="cutoffUtc"/>.</summary>
    /// <returns>Number of rows deleted.</returns>
    Task<int> PruneOlderThanAsync(DateTimeOffset cutoffUtc, int batchSize, CancellationToken ct = default);
}

/// <summary>
/// <see cref="ISqlStreamEventStore"/> implementation for SQL Server 2012+ using <c>Microsoft.Data.SqlClient</c>.
/// </summary>
public sealed class SqlServerStreamEventStore : ISqlStreamEventStore
{
    private const int MaxTopicLength = 200;
    private const int MaxKeyLength = 200;
    private const int MaxOriginLength = 128;

    private readonly SqlServerBackplaneOptions _options;
    private readonly IStreamWakeSignal? _wakeSignal;

    public SqlServerStreamEventStore(SqlServerBackplaneOptions options, IStreamWakeSignal? wakeSignal = null)
    {
        ArgumentNullException.ThrowIfNull(options);
        options.Validate();
        _options = options;
        _wakeSignal = wakeSignal;
        Queries = new SqlStreamQueries(options.Schema, options.TableName);
    }

    public SqlStreamQueries Queries { get; }

    /// <inheritdoc />
    public async Task EnsureSchemaAsync(CancellationToken ct = default)
    {
        await using SqlConnection connection = await OpenAsync(ct).ConfigureAwait(false);
        await using SqlCommand command = connection.CreateCommand();
        command.CommandText = Queries.CreateTableSql;
        await command.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task<long> AppendAsync(DbConnection connection, DbTransaction? transaction, StreamPublishRequest request, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(request);
        ValidateRequest(request);

        bool openedHere = false;
        if (connection.State != ConnectionState.Open)
        {
            if (transaction is not null)
            {
                throw new InvalidOperationException("The connection must be open when a transaction is supplied.");
            }

            await connection.OpenAsync(ct).ConfigureAwait(false);
            openedHere = true;
        }

        try
        {
            await using DbCommand command = connection.CreateCommand();
            command.Transaction = transaction;
            command.CommandText = Queries.InsertEventSql;
            AddParameter(command, "@Topic", DbType.String, request.Topic, MaxTopicLength);
            AddParameter(command, "@Op", DbType.Byte, (byte)request.Op);
            AddParameter(command, "@EntityKey", DbType.String, request.Key, MaxKeyLength);
            AddParameter(command, "@Version", DbType.Int64, request.Version);
            AddParameter(command, "@Origin", DbType.String, request.Origin, MaxOriginLength);
            AddParameter(command, "@PayloadJson", DbType.String, string.IsNullOrWhiteSpace(request.PayloadJson) ? null : request.PayloadJson, -1);
            AddParameter(command, "@CreatedAtUtc", DbType.DateTime2, (request.TimestampUtc ?? DateTimeOffset.UtcNow).UtcDateTime);

            object? scalar = await command.ExecuteScalarAsync(ct).ConfigureAwait(false);
            long eventId = scalar is null or DBNull ? 0 : Convert.ToInt64(scalar, System.Globalization.CultureInfo.InvariantCulture);

            if (transaction is null)
            {
                NotifyPublished();
            }

            return eventId;
        }
        finally
        {
            if (openedHere)
            {
                await connection.CloseAsync().ConfigureAwait(false);
            }
        }
    }

    /// <inheritdoc />
    public async Task<long> AppendAsync(StreamPublishRequest request, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        await using SqlConnection connection = await OpenAsync(ct).ConfigureAwait(false);
        return await AppendAsync(connection, null, request, ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public void NotifyPublished() => _wakeSignal?.Notify();

    /// <inheritdoc />
    public async Task<IReadOnlyList<SqlStreamEventRow>> ReadAfterAsync(byte[] lastRowVer, int batchSize, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(lastRowVer);
        if (lastRowVer.Length != RowVersionHelper.Length)
        {
            throw new ArgumentException("A rowversion must be exactly 8 bytes.", nameof(lastRowVer));
        }

        if (batchSize <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(batchSize), "Batch size must be greater than zero.");
        }

        await using SqlConnection connection = await OpenAsync(ct).ConfigureAwait(false);
        await using SqlCommand command = connection.CreateCommand();
        command.CommandText = Queries.ReadBatchSql;
        command.Parameters.Add(new SqlParameter("@BatchSize", SqlDbType.Int) { Value = batchSize });
        command.Parameters.Add(new SqlParameter("@LastRowVer", SqlDbType.Binary, RowVersionHelper.Length) { Value = lastRowVer });

        var rows = new List<SqlStreamEventRow>(Math.Min(batchSize, 1024));
        await using SqlDataReader reader = await command.ExecuteReaderAsync(CommandBehavior.SequentialAccess, ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            long eventId = reader.GetInt64(0);
            byte[] rowVer = reader.GetFieldValue<byte[]>(1);
            string topic = reader.GetString(2);
            var op = (StreamOp)reader.GetByte(3);
            string? entityKey = await reader.IsDBNullAsync(4, ct).ConfigureAwait(false) ? null : reader.GetString(4);
            long version = reader.GetInt64(5);
            string? origin = await reader.IsDBNullAsync(6, ct).ConfigureAwait(false) ? null : reader.GetString(6);
            string? payload = await reader.IsDBNullAsync(7, ct).ConfigureAwait(false) ? null : reader.GetString(7);
            DateTime created = reader.GetDateTime(8);

            rows.Add(new SqlStreamEventRow(
                eventId,
                rowVer,
                topic,
                op,
                entityKey,
                version,
                origin,
                payload,
                new DateTimeOffset(DateTime.SpecifyKind(created, DateTimeKind.Utc))));
        }

        return rows;
    }

    /// <inheritdoc />
    public async Task<byte[]> GetSafeWatermarkAsync(CancellationToken ct = default)
    {
        await using SqlConnection connection = await OpenAsync(ct).ConfigureAwait(false);
        await using SqlCommand command = connection.CreateCommand();
        command.CommandText = Queries.GetInitialWatermarkSql;
        object? scalar = await command.ExecuteScalarAsync(ct).ConfigureAwait(false);
        return scalar is byte[] { Length: RowVersionHelper.Length } bytes ? bytes : RowVersionHelper.Zero;
    }

    /// <inheritdoc />
    public async Task<int> PruneOlderThanAsync(DateTimeOffset cutoffUtc, int batchSize, CancellationToken ct = default)
    {
        if (batchSize <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(batchSize), "Batch size must be greater than zero.");
        }

        await using SqlConnection connection = await OpenAsync(ct).ConfigureAwait(false);
        await using SqlCommand command = connection.CreateCommand();
        command.CommandText = Queries.PruneOldEventsSql;
        command.Parameters.Add(new SqlParameter("@BatchSize", SqlDbType.Int) { Value = batchSize });
        command.Parameters.Add(new SqlParameter("@CutoffUtc", SqlDbType.DateTime2) { Value = cutoffUtc.UtcDateTime });
        return await command.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private async Task<SqlConnection> OpenAsync(CancellationToken ct)
    {
        var connection = new SqlConnection(_options.ConnectionString);
        try
        {
            await connection.OpenAsync(ct).ConfigureAwait(false);
            return connection;
        }
        catch
        {
            await connection.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    private static void ValidateRequest(StreamPublishRequest request)
    {
        if (request.Topic.Length > MaxTopicLength)
        {
            throw new ArgumentException($"Topic must be at most {MaxTopicLength} characters.", nameof(request));
        }

        if (request.Key is { Length: > MaxKeyLength })
        {
            throw new ArgumentException($"Key must be at most {MaxKeyLength} characters.", nameof(request));
        }

        if (request.Origin is { Length: > MaxOriginLength })
        {
            throw new ArgumentException($"Origin must be at most {MaxOriginLength} characters.", nameof(request));
        }
    }

    private static void AddParameter(DbCommand command, string name, DbType type, object? value, int size = 0)
    {
        DbParameter parameter = command.CreateParameter();
        parameter.ParameterName = name;
        parameter.DbType = type;
        parameter.Value = value ?? DBNull.Value;
        if (size != 0)
        {
            parameter.Size = size;
        }

        command.Parameters.Add(parameter);
    }
}
