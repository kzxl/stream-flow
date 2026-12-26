using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Diagnostics;
using System.Drawing;
using System.Drawing.Drawing2D;
using System.Drawing.Imaging;
using System.Globalization;
using System.IO;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using System.Windows.Forms;
using StreamFlow.Abstractions;
using StreamFlow.Client;
using StreamFlow.Client.WinForms;

namespace StreamFlow.Demo.WinForms;

/// <summary>
/// Live order board: <see cref="SseStreamClient"/> -> <see cref="StreamCoalescingBuffer"/> (100 ms) ->
/// <see cref="WinFormsStreamAdapter"/> -> <see cref="BindingSourceBatchTarget"/> (counted) -> <see cref="DataGridView"/>.
/// </summary>
public partial class DemoForm : Form
{
    public const string Topic = "orders";

    private static readonly TimeSpan FlushInterval = TimeSpan.FromMilliseconds(100);
    private static readonly CultureInfo Invariant = CultureInfo.InvariantCulture;
    private static readonly CultureInfo DisplayCulture = CultureInfo.GetCultureInfo("en-US");
    private const int MaxLogChars = 24_000;

    private readonly Uri _serverUri;
    private readonly DemoApiClient _api;
    private readonly BindingList<OrderRecord> _orders = new BindingList<OrderRecord>();
    private readonly Dictionary<string, OrderRecord> _byCode = new Dictionary<string, OrderRecord>(StringComparer.Ordinal);
    private readonly CountingBatchTarget _batchTarget;
    private readonly List<string> _logHistory = new List<string>();
    private readonly List<Font> _ownedFonts = new List<Font>();
    private readonly Font _statusFont;

    private StreamGateHandler? _gate;
    private SseStreamClient? _client;
    private StreamCoalescingBuffer? _buffer;
    private WinFormsStreamAdapter? _adapter;
    private ReplayWindow? _replayWindow;

    private long _rawEvents;
    private long _replayed;
    private long _resyncs;
    private long _staleBase;
    private int _snapshotReloads;
    private int _snapshotRowCount;
    private bool _everConnected;
    private bool _actionRunning;
    private bool _runtimeDisposed;
    private Task? _reloadTask;
    private string? _queuedReloadReason;

    public DemoForm()
        : this(new Uri("http://127.0.0.1:5188"))
    {
    }

    public DemoForm(Uri serverUri)
    {
        _serverUri = serverUri ?? throw new ArgumentNullException(nameof(serverUri));
        InitializeComponent();

        _api = new DemoApiClient(serverUri);
        _batchTarget = new CountingBatchTarget(new BindingSourceBatchTarget(ordersBindingSource));
        _statusFont = Own(new Font("Segoe UI Semibold", 9F, FontStyle.Regular, GraphicsUnit.Point));

        ApplyRuntimeChrome();
        ordersBindingSource.DataSource = _orders;
        EnableDoubleBuffering(ordersGrid);

        ordersGrid.CellFormatting += OnGridCellFormatting;
        burstButton.Click += OnBurstClick;
        replayButton.Click += OnReplayClick;
        resyncButton.Click += OnResyncClick;
        reconnectButton.Click += OnReconnectClick;
        telemetryTimer.Tick += (s, e) => RefreshTelemetry();
        Shown += OnFormShown;
        FormClosing += (s, e) => DisposeRuntime();
    }

    /// <summary>Connect automatically when the form is first shown. Capture mode drives <see cref="StartAsync"/> itself.</summary>
    public bool AutoConnectOnShown { get; set; } = true;

    public string RuntimeLabel =>
#if NET462
        ".NET Framework 4.6.2";
#else
        ".NET 8.0";
#endif

    public Uri ServerUri => _serverUri;

    public long RawEvents => Interlocked.Read(ref _rawEvents);

    public long UiRedraws => _batchTarget.Redraws;

    public long StaleDropped => _staleBase + (Volatile.Read(ref _buffer)?.StaleDroppedCount ?? 0);

    public long Replayed => Interlocked.Read(ref _replayed);

    public long Resyncs => Interlocked.Read(ref _resyncs);

    public int SnapshotReloads => _snapshotReloads;

    public int RowCount => _orders.Count;

    public int SnapshotRowCount => _snapshotRowCount;

    public bool IsConnected => _client?.State == StreamConnectionState.Connected;

    public string? ConnectionId => _client?.ConnId;

    public StreamCursor? CurrentCursor => _client?.GetCursor(Topic);

    /// <summary>Timestamped event-log lines, oldest first.</summary>
    public IReadOnlyList<string> LogHistory => _logHistory;

    /// <summary>
    /// Creates a fresh <see cref="SseStreamClient"/>, connects, subscribes to <see cref="Topic"/>, and binds the snapshot.
    /// </summary>
    public async Task StartAsync()
    {
        ThrowIfRuntimeDisposed();
        TearDownClient();
        ResetPipeline();
        _everConnected = false;

        var gate = new StreamGateHandler();
        var client = new SseStreamClient(new StreamClientOptions
        {
            BaseUri = _serverUri,
            RoutePrefix = "/rt",
            ReconnectOnNetworkChange = true,
            HttpMessageHandler = gate
        });
        client.OnEnvelope = OnEnvelope;
        client.OnResyncRequired = OnResyncRequired;
        client.OnStateChanged = state => PostToUi(() => ApplyConnectionState(client, state));
        client.OnError = ex => PostToUi(() => ReportStreamError(client, ex));
        _gate = gate;
        _client = client;

        SetConnectionPill("Connecting", Slate.WarnBack, Slate.WarnText);
        Log("connecting · " + _serverUri.GetLeftPart(UriPartial.Authority) + "/rt/stream");

        using (var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(15)))
        {
            await client.ConnectAsync(timeout.Token);
            IReadOnlyList<TopicSubscribeResult> results = await client.SubscribeAsync(new[] { Topic }, timeout.Token);
            foreach (TopicSubscribeResult result in results)
            {
                if (!result.Allowed)
                {
                    throw new InvalidOperationException("Subscription to '" + result.Topic + "' was denied: " + result.DenyReason);
                }
            }
        }

        Log("subscribed · topic '" + Topic + "' at " + FormatCursor(client.GetCursor(Topic)));
        await ReloadSnapshotAsync("snapshot loaded");
    }

    /// <summary>Waits until the stream is connected and the bound row count equals the latest snapshot.</summary>
    public Task<bool> WaitForReadyAsync(TimeSpan timeout) =>
        WaitUntilAsync(() => IsConnected && _snapshotRowCount > 0 && _orders.Count == _snapshotRowCount && IsReloadIdle, timeout);

    /// <summary>
    /// Real <c>POST /api/demo/burst</c>; completes once every published event reached the client and the coalescing
    /// buffer flushed into the grid.
    /// </summary>
    public async Task<BurstResult> RunBurstAsync(int count = 2000, int keys = 25)
    {
        SseStreamClient client = RequireConnectedClient();
        long raw0 = RawEvents;
        long redraws0 = UiRedraws;
        long stale0 = StaleDropped;
        var watch = Stopwatch.StartNew();

        Log("burst requested · count=" + count.ToString("N0", Invariant) + " keys=" + keys.ToString(Invariant));
        DemoBurstResponse response = await _api.PostBurstAsync(count, keys);
        bool arrived = await WaitUntilAsync(
            () => CursorReached(client, response.Epoch, response.Seq) && RawEvents - raw0 >= response.Published,
            TimeSpan.FromSeconds(5));
        await WaitForFlushAsync();
        watch.Stop();

        long raw = RawEvents - raw0;
        if (!arrived)
        {
            throw new TimeoutException(
                "Burst timed out: received " + raw.ToString("N0", Invariant) + " of " + response.Published.ToString("N0", Invariant)
                + " events (cursor " + FormatCursor(client.GetCursor(Topic)) + ", expected " + response.Epoch + ":"
                + response.Seq.ToString(Invariant) + ").");
        }

        var result = new BurstResult(
            response.Published,
            response.StaleSent,
            response.ElapsedMs,
            raw,
            UiRedraws - redraws0,
            StaleDropped - stale0,
            watch.Elapsed.TotalMilliseconds,
            response.Epoch + ":" + response.Seq.ToString(Invariant));
        Log(result.Summary);
        RefreshTelemetry();
        return result;
    }

    /// <summary>
    /// Pauses the transport and kills the live socket, publishes <c>POST /api/demo/gap</c> while offline, then lets the
    /// client reconnect with its tracked <c>(epoch, seq)</c> cursor so the server replays exactly the missed events.
    /// </summary>
    public async Task<GapReplayResult> SimulateGapReplayAsync(int count = 50)
    {
        SseStreamClient client = RequireConnectedClient();
        StreamGateHandler gate = _gate ?? throw new InvalidOperationException("Stream transport is not initialized.");
        StreamCursor before = client.GetCursor(Topic) ?? throw new InvalidOperationException("No cursor tracked for '" + Topic + "' yet.");
        long replayed0 = Replayed;
        string? oldConnId = client.ConnId;
        DemoCursorResponse gap;

        gate.Close();
        try
        {
            client.TriggerReconnectNow();
            if (!await WaitUntilAsync(() => client.State != StreamConnectionState.Connected, TimeSpan.FromSeconds(3)))
            {
                throw new TimeoutException("The stream did not disconnect after TriggerReconnectNow.");
            }

            Log("disconnected · transport paused at cursor " + before.ToWireId());
            gap = await _api.PostGapAsync(count);
            Log("gap published offline · " + gap.Published.ToString("N0", Invariant) + " events · server at "
                + gap.Epoch + ":" + gap.Seq.ToString(Invariant));
            Volatile.Write(ref _replayWindow, new ReplayWindow(before.Epoch, before.Seq, gap.Seq));
        }
        finally
        {
            gate.Open();
        }

        bool recovered;
        try
        {
            recovered = await WaitUntilAsync(
                () => client.State == StreamConnectionState.Connected
                    && CursorReached(client, gap.Epoch, gap.Seq)
                    && Replayed - replayed0 >= gap.Published,
                TimeSpan.FromSeconds(10));
        }
        finally
        {
            Volatile.Write(ref _replayWindow, null);
        }

        await WaitForFlushAsync();
        long replayed = Replayed - replayed0;
        if (!recovered)
        {
            throw new TimeoutException(
                "Gap replay timed out: recovered " + replayed.ToString(Invariant) + " of " + gap.Published.ToString(Invariant)
                + " events (cursor " + FormatCursor(client.GetCursor(Topic)) + ").");
        }

        var result = new GapReplayResult(before.ToWireId(), FormatCursor(client.GetCursor(Topic)), gap.Published, replayed, oldConnId, client.ConnId);
        Log("Gap replay complete: reconnected with " + result.ResumeCursor + ", "
            + result.Replayed.ToString("N0", Invariant) + " missed events recovered");
        RefreshTelemetry();
        return result;
    }

    /// <summary>
    /// Real <c>POST /api/demo/reset-epoch</c>; completes once the client received <c>resync</c> and reloaded the snapshot.
    /// </summary>
    public async Task<ResyncResult> ForceEpochResyncAsync()
    {
        SseStreamClient client = RequireConnectedClient();
        string oldCursor = FormatCursor(client.GetCursor(Topic));
        int reloads0 = _snapshotReloads;
        long resyncs0 = Resyncs;

        DemoCursorResponse reset = await _api.ResetEpochAsync();
        Log("epoch reset · server now at " + reset.Epoch + ":" + reset.Seq.ToString(Invariant));

        Func<bool> reloaded = () => Resyncs > resyncs0 && _snapshotReloads > reloads0 && IsReloadIdle;
        bool ok = await WaitUntilAsync(reloaded, TimeSpan.FromSeconds(4));
        if (!ok)
        {
            // No live resync frame yet: reconnecting with the stale-epoch cursor makes the server answer with resync.
            Log("no live resync frame · reconnecting with stale cursor " + oldCursor);
            client.TriggerReconnectNow();
            ok = await WaitUntilAsync(reloaded, TimeSpan.FromSeconds(8));
        }

        if (!ok)
        {
            throw new TimeoutException("Epoch resync timed out: no resync/snapshot reload observed.");
        }

        await WaitForFlushAsync();
        var result = new ResyncResult(oldCursor, FormatCursor(client.GetCursor(Topic)), reset.Epoch, _orders.Count);
        Log("Epoch resync complete: reloaded " + result.Rows.ToString(Invariant) + "-row snapshot");
        RefreshTelemetry();
        return result;
    }

    /// <summary>Renders the whole form (shown and laid out) into a PNG file.</summary>
    public void SaveScreenshot(string path)
    {
        if (string.IsNullOrWhiteSpace(path))
        {
            throw new ArgumentException("A screenshot path is required.", nameof(path));
        }

        if (!Visible || WindowState == FormWindowState.Minimized)
        {
            throw new InvalidOperationException("The form must be shown before taking a screenshot.");
        }

        RefreshTelemetry();
        PerformLayout();
        Refresh();
        Application.DoEvents();

        string? directory = Path.GetDirectoryName(Path.GetFullPath(path));
        if (!string.IsNullOrEmpty(directory))
        {
            Directory.CreateDirectory(directory);
        }

        using (var bitmap = new Bitmap(Width, Height))
        {
            DrawToBitmap(bitmap, new Rectangle(0, 0, Width, Height));
            bitmap.Save(path, ImageFormat.Png);
        }

        Log("screenshot saved · " + Path.GetFileName(path));
    }

    /// <summary>Appends a timestamped line to the event log (thread-safe).</summary>
    public void Log(string message)
    {
        if (InvokeRequired)
        {
            PostToUi(() => Log(message));
            return;
        }

        string line = DateTime.Now.ToString("HH:mm:ss.fff", Invariant) + "  " + message;
        _logHistory.Add(line);
        if (IsDisposed)
        {
            return;
        }

        if (logTextBox.TextLength > MaxLogChars)
        {
            string text = logTextBox.Text;
            int cut = text.IndexOf('\n', text.Length / 2);
            logTextBox.Text = cut > 0 ? text.Substring(cut + 1) : string.Empty;
        }

        logTextBox.AppendText(line + Environment.NewLine);
    }

    // ---------------------------------------------------------------- stream callbacks (reader thread)

    private void OnEnvelope(StreamEnvelope envelope)
    {
        if (!string.Equals(envelope.Topic, Topic, StringComparison.Ordinal))
        {
            return;
        }

        switch (envelope.Op)
        {
            case StreamOp.Upsert:
            case StreamOp.Patch:
            case StreamOp.Delete:
                break;
            default:
                return; // Resync is handled by OnResyncRequired; signals are not rendered.
        }

        Interlocked.Increment(ref _rawEvents);
        ReplayWindow? window = Volatile.Read(ref _replayWindow);
        if (window != null && window.Contains(envelope))
        {
            Interlocked.Increment(ref _replayed);
        }

        Volatile.Read(ref _buffer)?.Enqueue(envelope);
    }

    private void OnResyncRequired(string topic)
    {
        if (!string.Equals(topic, Topic, StringComparison.Ordinal))
        {
            return;
        }

        Interlocked.Increment(ref _resyncs);
        PostToUi(() =>
        {
            Log("resync required · topic '" + topic + "' · cursor " + FormatCursor(_client?.GetCursor(Topic)));
            ResetPipeline();
            ObserveReload(ReloadSnapshotAsync("resync reloaded"));
        });
    }

    // ---------------------------------------------------------------- UI-thread state

    private void ApplyConnectionState(SseStreamClient client, StreamConnectionState state)
    {
        if (!ReferenceEquals(client, _client))
        {
            return;
        }

        switch (state)
        {
            case StreamConnectionState.Connected:
                string connId = client.ConnId ?? "?";
                SetConnectionPill("Connected · " + connId, Slate.OkBack, Slate.OkText);
                if (_everConnected)
                {
                    Log("reconnected · " + connId + " · resumed from " + FormatCursor(client.GetCursor(Topic)));
                }
                else
                {
                    Log("connected · " + connId);
                }

                _everConnected = true;
                break;
            case StreamConnectionState.Connecting:
                SetConnectionPill("Connecting", Slate.WarnBack, Slate.WarnText);
                break;
            case StreamConnectionState.Reconnecting:
                SetConnectionPill("Reconnecting", Slate.WarnBack, Slate.WarnText);
                break;
            case StreamConnectionState.Disconnected:
                SetConnectionPill("Disconnected", Slate.ErrorBack, Slate.ErrorText);
                Log("disconnected · stream loop stopped");
                break;
            default:
                SetConnectionPill("Closed", Slate.NeutralBack, Slate.Muted);
                break;
        }
    }

    private void ReportStreamError(SseStreamClient client, Exception error)
    {
        if (!ReferenceEquals(client, _client))
        {
            return;
        }

        Log("error · " + error.GetType().Name + ": " + error.Message);
        if (client.State != StreamConnectionState.Connected)
        {
            SetConnectionPill("Error · retrying", Slate.ErrorBack, Slate.ErrorText);
        }
    }

    private void ApplyCoalescedBatch(CoalescedBatch batch)
    {
        foreach (StreamEnvelope envelope in batch.Upserts)
        {
            ApplyKeyed(envelope);
        }

        foreach (StreamEnvelope envelope in batch.Patches)
        {
            ApplyKeyed(envelope);
        }

        foreach (StreamEnvelope envelope in batch.Deletes)
        {
            string key = envelope.Key ?? string.Empty;
            if (_byCode.TryGetValue(key, out OrderRecord? existing))
            {
                _byCode.Remove(key);
                _orders.Remove(existing);
            }
        }
    }

    private void ApplyKeyed(StreamEnvelope envelope)
    {
        Dictionary<string, object?>? fields = OrderJson.ParsePayload(envelope.PayloadJson);
        string key = envelope.Key ?? (fields != null ? DemoJson.GetString(fields, "code") : null) ?? string.Empty;
        if (key.Length == 0)
        {
            return;
        }

        if (!_byCode.TryGetValue(key, out OrderRecord? record))
        {
            record = new OrderRecord { Code = key };
            _byCode[key] = record;
            _orders.Add(record);
        }
        else if (envelope.Version > 0 && record.Version >= envelope.Version)
        {
            return; // Already at (or past) this version, e.g. from a newer snapshot.
        }

        if (fields != null)
        {
            OrderJson.Apply(record, fields);
            if (!fields.ContainsKey("updatedUtc"))
            {
                record.UpdatedTime = envelope.TimestampUtc.LocalDateTime;
            }
        }

        if (envelope.Version > record.Version)
        {
            record.Version = envelope.Version;
        }
    }

    private Task ReloadSnapshotAsync(string reason)
    {
        if (_reloadTask != null && !_reloadTask.IsCompleted)
        {
            _queuedReloadReason = reason;
            return _reloadTask;
        }

        _reloadTask = ReloadLoopAsync(reason);
        return _reloadTask;
    }

    private bool IsReloadIdle => _reloadTask == null || _reloadTask.IsCompleted;

    private async Task ReloadLoopAsync(string reason)
    {
        string? next = reason;
        while (next != null)
        {
            _queuedReloadReason = null;
            DemoSnapshot snapshot;
            try
            {
                snapshot = await _api.GetSnapshotAsync();
            }
            catch (Exception ex)
            {
                Log("snapshot failed · " + ex.GetType().Name + ": " + ex.Message);
                throw;
            }

            if (_runtimeDisposed)
            {
                return;
            }

            _batchTarget.BeginUpdate();
            try
            {
                _orders.Clear();
                _byCode.Clear();
                foreach (Dictionary<string, object?> row in snapshot.Rows)
                {
                    var record = new OrderRecord();
                    OrderJson.Apply(record, row);
                    if (record.Code.Length == 0 || _byCode.ContainsKey(record.Code))
                    {
                        continue;
                    }

                    _byCode[record.Code] = record;
                    _orders.Add(record);
                }
            }
            finally
            {
                _batchTarget.EndUpdate();
            }

            _snapshotRowCount = _orders.Count;
            _snapshotReloads++;
            Log(next + " · " + _orders.Count.ToString(Invariant) + " rows · snapshot "
                + snapshot.Epoch + ":" + snapshot.Seq.ToString(Invariant));
            RefreshTelemetry();
            next = _queuedReloadReason;
        }
    }

    private void ObserveReload(Task task)
    {
        task.ContinueWith(
            static t => _ = t.Exception, // Already logged inside ReloadLoopAsync.
            CancellationToken.None,
            TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
    }

    /// <summary>Replaces the coalescing buffer + adapter (fresh version guard after an epoch resync).</summary>
    private void ResetPipeline()
    {
        WinFormsStreamAdapter? oldAdapter = _adapter;
        StreamCoalescingBuffer? oldBuffer = _buffer;

        var buffer = new StreamCoalescingBuffer(new StreamCoalescingOptions { FlushInterval = FlushInterval });
        buffer.OnFlushError += ex => Log("flush error · " + ex.Message);
        _adapter = new WinFormsStreamAdapter(this, _batchTarget, buffer, ApplyCoalescedBatch);
        Volatile.Write(ref _buffer, buffer);

        if (oldBuffer != null)
        {
            _staleBase += oldBuffer.StaleDroppedCount;
        }

        oldAdapter?.Dispose();
        oldBuffer?.Dispose();
    }

    private void RefreshTelemetry()
    {
        if (IsDisposed)
        {
            return;
        }

        long raw = RawEvents;
        long redraws = UiRedraws;
        rawEventsCell.Text = raw.ToString("N0", Invariant);
        uiRedrawsCell.Text = redraws.ToString("N0", Invariant);
        redrawSavedCell.Text = raw == 0
            ? "--"
            : (Math.Max(0, 1 - ((double)redraws / raw)) * 100).ToString("0.0", Invariant) + "%";
        staleDroppedCell.Text = StaleDropped.ToString("N0", Invariant);
        replayedCell.Text = Replayed.ToString("N0", Invariant);
        resyncsCell.Text = Resyncs.ToString("N0", Invariant);
        cursorLabel.Text = FormatCursor(_client?.GetCursor(Topic));
    }

    private void SetConnectionPill(string text, Color fill, Color ink)
    {
        connectionPill.FillColor = fill;
        connectionPill.ForeColor = ink;
        connectionPill.Text = text;
    }

    private void ApplyRuntimeChrome()
    {
        runtimePill.Text = RuntimeLabel;
        Text = "StreamFlow Live Orders · " + RuntimeLabel;

        Font cellFont = Own(CreateMonoFont(9.5F, FontStyle.Bold));
        foreach (TelemetryCell cell in new[] { rawEventsCell, uiRedrawsCell, redrawSavedCell, staleDroppedCell, replayedCell, resyncsCell })
        {
            cell.Font = cellFont;
        }

        cursorLabel.Font = Own(CreateMonoFont(9F, FontStyle.Regular));
        logTextBox.Font = Own(CreateMonoFont(9F, FontStyle.Regular));

        quantityColumn.DefaultCellStyle.FormatProvider = DisplayCulture;
        amountColumn.DefaultCellStyle.FormatProvider = DisplayCulture;
        versionColumn.DefaultCellStyle.FormatProvider = DisplayCulture;
        updatedColumn.DefaultCellStyle.FormatProvider = DisplayCulture;
        RefreshTelemetry();
    }

    private void OnGridCellFormatting(object? sender, DataGridViewCellFormattingEventArgs e)
    {
        if (e.ColumnIndex != statusColumn.Index || e.RowIndex < 0 || e.CellStyle == null || e.Value is not string status)
        {
            return;
        }

        Color color = status switch
        {
            "Delivered" => Slate.OkText,
            "Shipped" => Slate.InfoText,
            "Packing" => Slate.WarnText,
            _ => Slate.Muted
        };
        e.CellStyle.ForeColor = color;
        e.CellStyle.SelectionForeColor = color;
        e.CellStyle.Font = _statusFont;
    }

    // ---------------------------------------------------------------- buttons

    private async void OnFormShown(object? sender, EventArgs e)
    {
        telemetryTimer.Start();
        if (!AutoConnectOnShown)
        {
            return;
        }

        await RunActionAsync(StartAsync);
    }

    private async void OnBurstClick(object? sender, EventArgs e) => await RunActionAsync(() => RunBurstAsync());

    private async void OnReplayClick(object? sender, EventArgs e) => await RunActionAsync(() => SimulateGapReplayAsync());

    private async void OnResyncClick(object? sender, EventArgs e) => await RunActionAsync(() => ForceEpochResyncAsync());

    private async void OnReconnectClick(object? sender, EventArgs e)
    {
        SseStreamClient? client = _client;
        if (client != null
            && (client.State == StreamConnectionState.Connected
                || client.State == StreamConnectionState.Connecting
                || client.State == StreamConnectionState.Reconnecting))
        {
            Log("reconnect requested · resuming from " + FormatCursor(client.GetCursor(Topic)));
            client.TriggerReconnectNow();
            return;
        }

        await RunActionAsync(StartAsync);
    }

    private async Task RunActionAsync(Func<Task> action)
    {
        if (_actionRunning)
        {
            return;
        }

        _actionRunning = true;
        SetActionsEnabled(false);
        try
        {
            await action();
        }
        catch (Exception ex)
        {
            Log("failed · " + ex.GetType().Name + ": " + ex.Message);
            if (!IsConnected)
            {
                SetConnectionPill("Error", Slate.ErrorBack, Slate.ErrorText);
            }
        }
        finally
        {
            _actionRunning = false;
            SetActionsEnabled(true);
        }
    }

    private void SetActionsEnabled(bool enabled)
    {
        if (IsDisposed)
        {
            return;
        }

        burstButton.Enabled = enabled;
        replayButton.Enabled = enabled;
        resyncButton.Enabled = enabled;
        reconnectButton.Enabled = enabled;
    }

    // ---------------------------------------------------------------- helpers

    private SseStreamClient RequireConnectedClient()
    {
        ThrowIfRuntimeDisposed();
        SseStreamClient? client = _client;
        if (client == null || client.State != StreamConnectionState.Connected)
        {
            throw new InvalidOperationException("The stream is not connected.");
        }

        return client;
    }

    private static bool CursorReached(SseStreamClient client, string epoch, long seq)
    {
        StreamCursor? cursor = client.GetCursor(Topic);
        return cursor.HasValue
            && string.Equals(cursor.Value.Epoch, epoch, StringComparison.Ordinal)
            && cursor.Value.Seq >= seq;
    }

    /// <summary>Waits until the buffer is drained and the last marshalled batch has been applied on this thread.</summary>
    private async Task WaitForFlushAsync()
    {
        await WaitUntilAsync(() => (Volatile.Read(ref _buffer)?.PendingKeyCount ?? 0) == 0, TimeSpan.FromSeconds(2));
        await Task.Delay(FlushInterval + TimeSpan.FromMilliseconds(150));
    }

    private static async Task<bool> WaitUntilAsync(Func<bool> condition, TimeSpan timeout)
    {
        var watch = Stopwatch.StartNew();
        while (!condition())
        {
            if (watch.Elapsed >= timeout)
            {
                return false;
            }

            await Task.Delay(25);
        }

        return true;
    }

    private static string FormatCursor(StreamCursor? cursor)
    {
        if (!cursor.HasValue)
        {
            return "--:--";
        }

        string epoch = cursor.Value.Epoch;
        if (epoch.Length > 12)
        {
            epoch = epoch.Substring(0, 8) + "…";
        }

        return epoch + ":" + cursor.Value.Seq.ToString(Invariant);
    }

    private void PostToUi(Action action)
    {
        if (IsDisposed || Disposing || !IsHandleCreated)
        {
            return;
        }

        try
        {
            BeginInvoke(action);
        }
        catch (ObjectDisposedException)
        {
            // Form disposed between the guard and the post.
        }
        catch (InvalidOperationException)
        {
            // Handle destroyed between the guard and the post.
        }
    }

    private Font Own(Font font)
    {
        _ownedFonts.Add(font);
        return font;
    }

    private static Font CreateMonoFont(float size, FontStyle style)
    {
        foreach (string family in new[] { "Cascadia Code", "Consolas" })
        {
            var font = new Font(family, size, style, GraphicsUnit.Point);
            if (string.Equals(font.Name, family, StringComparison.OrdinalIgnoreCase))
            {
                return font;
            }

            font.Dispose();
        }

        return new Font(FontFamily.GenericMonospace, size, style, GraphicsUnit.Point);
    }

    private static void EnableDoubleBuffering(DataGridView grid)
    {
        PropertyInfo? property = typeof(DataGridView).GetProperty("DoubleBuffered", BindingFlags.Instance | BindingFlags.NonPublic);
        property?.SetValue(grid, true, null);
    }

    private void TearDownClient()
    {
        SseStreamClient? client = _client;
        StreamGateHandler? gate = _gate;
        _client = null;
        _gate = null;
        if (client != null)
        {
            client.OnEnvelope = null;
            client.OnResyncRequired = null;
            client.OnStateChanged = null;
            client.OnError = null;
            client.Dispose();
        }

        gate?.Open();
        gate?.Dispose();
    }

    private void ThrowIfRuntimeDisposed()
    {
        if (_runtimeDisposed)
        {
            throw new ObjectDisposedException(nameof(DemoForm));
        }
    }

    /// <summary>Releases the stream client, pipeline, HTTP clients, and owned fonts (idempotent).</summary>
    private void DisposeRuntime()
    {
        if (_runtimeDisposed)
        {
            return;
        }

        _runtimeDisposed = true;
        telemetryTimer?.Stop();
        TearDownClient();
        _adapter?.Dispose();
        _adapter = null;
        StreamCoalescingBuffer? buffer = _buffer;
        if (buffer != null)
        {
            _staleBase += buffer.StaleDroppedCount;
            Volatile.Write(ref _buffer, null);
            buffer.Dispose();
        }

        _api?.Dispose();
        foreach (Font font in _ownedFonts)
        {
            font.Dispose();
        }

        _ownedFonts.Clear();
    }

    private sealed class ReplayWindow
    {
        public ReplayWindow(string epoch, long fromExclusive, long toInclusive)
        {
            Epoch = epoch;
            FromExclusive = fromExclusive;
            ToInclusive = toInclusive;
        }

        public string Epoch { get; }

        public long FromExclusive { get; }

        public long ToInclusive { get; }

        public bool Contains(StreamEnvelope envelope) =>
            envelope.Seq > FromExclusive
            && envelope.Seq <= ToInclusive
            && string.Equals(envelope.Epoch, Epoch, StringComparison.Ordinal);
    }
}

/// <summary>Outcome of <see cref="DemoForm.RunBurstAsync"/>.</summary>
public sealed class BurstResult
{
    public BurstResult(long published, long staleSent, double serverElapsedMs, long rawEvents, long uiRedraws, long staleDropped, double clientElapsedMs, string cursor)
    {
        Published = published;
        StaleSent = staleSent;
        ServerElapsedMs = serverElapsedMs;
        RawEvents = rawEvents;
        UiRedraws = uiRedraws;
        StaleDropped = staleDropped;
        ClientElapsedMs = clientElapsedMs;
        Cursor = cursor;
    }

    public long Published { get; }

    public long StaleSent { get; }

    public double ServerElapsedMs { get; }

    public long RawEvents { get; }

    public long UiRedraws { get; }

    public long StaleDropped { get; }

    public double ClientElapsedMs { get; }

    public string Cursor { get; }

    /// <summary>Share of raw events that did not cost a UI redraw, in percent.</summary>
    public double RedrawSavedPercent => RawEvents == 0 ? 0 : Math.Max(0, 1 - ((double)UiRedraws / RawEvents)) * 100;

    public string Summary =>
        "Burst complete: " + RawEvents.ToString("N0", CultureInfo.InvariantCulture) + " raw events -> "
        + UiRedraws.ToString("N0", CultureInfo.InvariantCulture) + " UI redraws ("
        + RedrawSavedPercent.ToString("0.0", CultureInfo.InvariantCulture) + "% saved), "
        + StaleDropped.ToString("N0", CultureInfo.InvariantCulture) + " stale dropped";
}

/// <summary>Outcome of <see cref="DemoForm.SimulateGapReplayAsync"/>.</summary>
public sealed class GapReplayResult
{
    public GapReplayResult(string resumeCursor, string finalCursor, long published, long replayed, string? previousConnId, string? connId)
    {
        ResumeCursor = resumeCursor;
        FinalCursor = finalCursor;
        Published = published;
        Replayed = replayed;
        PreviousConnId = previousConnId;
        ConnId = connId;
    }

    /// <summary>The <c>epoch:seq</c> cursor the client reconnected with.</summary>
    public string ResumeCursor { get; }

    public string FinalCursor { get; }

    public long Published { get; }

    public long Replayed { get; }

    public string? PreviousConnId { get; }

    public string? ConnId { get; }
}

/// <summary>Outcome of <see cref="DemoForm.ForceEpochResyncAsync"/>.</summary>
public sealed class ResyncResult
{
    public ResyncResult(string previousCursor, string finalCursor, string serverEpoch, int rows)
    {
        PreviousCursor = previousCursor;
        FinalCursor = finalCursor;
        ServerEpoch = serverEpoch;
        Rows = rows;
    }

    public string PreviousCursor { get; }

    public string FinalCursor { get; }

    public string ServerEpoch { get; }

    public int Rows { get; }
}

/// <summary>
/// Wraps an <see cref="IBatchUpdateTarget"/> and counts completed outermost <c>BeginUpdate/EndUpdate</c> pairs,
/// i.e. real UI redraws.
/// </summary>
public sealed class CountingBatchTarget : IBatchUpdateTarget
{
    private readonly IBatchUpdateTarget _inner;
    private int _depth;
    private long _redraws;

    public CountingBatchTarget(IBatchUpdateTarget inner)
    {
        _inner = inner ?? throw new ArgumentNullException(nameof(inner));
    }

    public long Redraws => Interlocked.Read(ref _redraws);

    public void BeginUpdate()
    {
        _depth++;
        _inner.BeginUpdate();
    }

    public void EndUpdate()
    {
        if (_depth == 0)
        {
            return;
        }

        _inner.EndUpdate();
        if (--_depth == 0)
        {
            Interlocked.Increment(ref _redraws);
        }
    }
}

/// <summary>Living Slate palette.</summary>
internal static class Slate
{
    public static readonly Color Surface = Color.White;
    public static readonly Color Canvas = Hex(0xF8FAFC);
    public static readonly Color HeaderBack = Hex(0xF1F5F9);
    public static readonly Color LogBack = Hex(0xF1F5F9);
    public static readonly Color Border = Hex(0xE2E8F0);
    public static readonly Color BorderStrong = Hex(0xCBD5E1);
    public static readonly Color Ink = Hex(0x0F172A);
    public static readonly Color Muted = Hex(0x475569);
    public static readonly Color Subtle = Hex(0x64748B);
    public static readonly Color SelectionBack = Hex(0xDBEAFE);
    public static readonly Color Primary = Hex(0x1D4ED8);
    public static readonly Color PrimaryHover = Hex(0x1E40AF);
    public static readonly Color PrimaryPressed = Hex(0x1E3A8A);
    public static readonly Color InfoBack = Hex(0xEFF6FF);
    public static readonly Color InfoText = Hex(0x1D4ED8);
    public static readonly Color OkBack = Hex(0xECFDF5);
    public static readonly Color OkText = Hex(0x047857);
    public static readonly Color WarnBack = Hex(0xFFFBEB);
    public static readonly Color WarnText = Hex(0xB45309);
    public static readonly Color ErrorBack = Hex(0xFFF1F2);
    public static readonly Color ErrorText = Hex(0xBE123C);
    public static readonly Color NeutralBack = Hex(0xF1F5F9);

    private static Color Hex(int rgb) => Color.FromArgb((rgb >> 16) & 0xFF, (rgb >> 8) & 0xFF, rgb & 0xFF);
}

/// <summary>Rounded status pill that sizes itself to its text.</summary>
internal sealed class PillLabel : Control
{
    private Color _fillColor = Slate.InfoBack;

    public PillLabel()
    {
        SetStyle(
            ControlStyles.UserPaint | ControlStyles.AllPaintingInWmPaint | ControlStyles.OptimizedDoubleBuffer
            | ControlStyles.ResizeRedraw | ControlStyles.SupportsTransparentBackColor,
            true);
        SetStyle(ControlStyles.Selectable, false);
        TabStop = false;
        AutoSize = true;
    }

    [DefaultValue(typeof(Color), "239, 246, 255")]
    public Color FillColor
    {
        get => _fillColor;
        set
        {
            if (_fillColor != value)
            {
                _fillColor = value;
                Invalidate();
            }
        }
    }

    public override Size GetPreferredSize(Size proposedSize)
    {
        Size text = TextRenderer.MeasureText(Text, Font, Size.Empty, TextFormatFlags.NoPadding | TextFormatFlags.SingleLine);
        return new Size(text.Width + Padding.Horizontal, text.Height + Padding.Vertical);
    }

    protected override void OnTextChanged(EventArgs e)
    {
        base.OnTextChanged(e);
        Relayout();
    }

    protected override void OnFontChanged(EventArgs e)
    {
        base.OnFontChanged(e);
        Relayout();
    }

    protected override void OnPaddingChanged(EventArgs e)
    {
        base.OnPaddingChanged(e);
        Relayout();
    }

    protected override void OnPaint(PaintEventArgs e)
    {
        Graphics g = e.Graphics;
        g.Clear(BackColor);
        g.SmoothingMode = SmoothingMode.AntiAlias;
        var bounds = new RectangleF(0, 0, Width - 1, Height - 1);
        float radius = Math.Min(bounds.Height, bounds.Width) / 2F;
        using (GraphicsPath path = RoundedRect(bounds, radius))
        using (var brush = new SolidBrush(_fillColor))
        {
            g.FillPath(brush, path);
        }

        TextRenderer.DrawText(
            g,
            Text,
            Font,
            ClientRectangle,
            ForeColor,
            _fillColor,
            TextFormatFlags.HorizontalCenter | TextFormatFlags.VerticalCenter | TextFormatFlags.SingleLine | TextFormatFlags.NoPadding);
    }

    private void Relayout()
    {
        if (AutoSize)
        {
            Size = GetPreferredSize(Size.Empty);
        }

        Parent?.PerformLayout(this, nameof(Text));
        Invalidate();
    }

    private static GraphicsPath RoundedRect(RectangleF r, float radius)
    {
        var path = new GraphicsPath();
        float d = radius * 2;
        if (d <= 0)
        {
            path.AddRectangle(r);
            return path;
        }

        path.AddArc(r.X, r.Y, d, d, 180, 90);
        path.AddArc(r.Right - d, r.Y, d, d, 270, 90);
        path.AddArc(r.Right - d, r.Bottom - d, d, d, 0, 90);
        path.AddArc(r.X, r.Bottom - d, d, d, 90, 90);
        path.CloseFigure();
        return path;
    }
}

/// <summary>Flat bordered telemetry readout: small caption above a monospace value (<see cref="Control.Text"/>).</summary>
internal sealed class TelemetryCell : Control
{
    private readonly Font _captionFont = new Font("Segoe UI", 7.5F, FontStyle.Regular, GraphicsUnit.Point);
    private string _caption = string.Empty;
    private Color _captionColor = Slate.Subtle;
    private Color _borderColor = Slate.Border;

    public TelemetryCell()
    {
        SetStyle(
            ControlStyles.UserPaint | ControlStyles.AllPaintingInWmPaint | ControlStyles.OptimizedDoubleBuffer | ControlStyles.ResizeRedraw,
            true);
        SetStyle(ControlStyles.Selectable, false);
        TabStop = false;
    }

    [DefaultValue("")]
    public string Caption
    {
        get => _caption;
        set
        {
            _caption = value ?? string.Empty;
            Invalidate();
        }
    }

    public Color CaptionColor
    {
        get => _captionColor;
        set
        {
            _captionColor = value;
            Invalidate();
        }
    }

    public Color BorderColor
    {
        get => _borderColor;
        set
        {
            _borderColor = value;
            Invalidate();
        }
    }

    protected override void OnTextChanged(EventArgs e)
    {
        base.OnTextChanged(e);
        Invalidate();
    }

    protected override void OnPaint(PaintEventArgs e)
    {
        Graphics g = e.Graphics;
        g.Clear(BackColor);
        using (var pen = new Pen(_borderColor))
        {
            g.DrawRectangle(pen, 0, 0, Width - 1, Height - 1);
        }

        const TextFormatFlags flags = TextFormatFlags.NoPadding | TextFormatFlags.SingleLine | TextFormatFlags.EndEllipsis | TextFormatFlags.Left;
        int captionHeight = TextRenderer.MeasureText("Ag", _captionFont, Size.Empty, flags).Height;
        int valueHeight = TextRenderer.MeasureText("0", Font, Size.Empty, flags).Height;
        int gap = Math.Max(1, captionHeight / 6);
        int top = Math.Max(2, (Height - captionHeight - gap - valueHeight) / 2);
        int left = Math.Max(6, Height / 5);
        int width = Math.Max(0, Width - (left * 2));

        TextRenderer.DrawText(g, _caption, _captionFont, new Rectangle(left, top, width, captionHeight), _captionColor, BackColor, flags);
        TextRenderer.DrawText(g, Text, Font, new Rectangle(left, top + captionHeight + gap, width, valueHeight), ForeColor, BackColor, flags);
    }

    protected override void Dispose(bool disposing)
    {
        if (disposing)
        {
            _captionFont.Dispose();
        }

        base.Dispose(disposing);
    }
}
