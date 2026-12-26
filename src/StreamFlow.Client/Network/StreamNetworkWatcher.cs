using System;
using System.Net.NetworkInformation;
using System.Threading;

namespace StreamFlow.Client;

/// <summary>
/// Debounced watcher over <see cref="NetworkChange.NetworkAvailabilityChanged"/> and
/// <see cref="NetworkChange.NetworkAddressChanged"/>. A burst of OS notifications (Wi-Fi roam, VPN up/down, DHCP renew)
/// is coalesced into a single callback raised <see cref="Debounce"/> after the last notification.
/// </summary>
/// <remarks>
/// Callbacks run on a thread-pool thread. Exceptions thrown by handlers are swallowed so a faulty handler cannot crash
/// the timer thread. <see cref="Dispose"/> unsubscribes from the process-wide <see cref="NetworkChange"/> events, which
/// would otherwise keep this instance (and its handlers) alive for the lifetime of the process.
/// </remarks>
public sealed class StreamNetworkWatcher : IDisposable
{
    /// <summary>Default debounce window (300 ms).</summary>
    public static readonly TimeSpan DefaultDebounce = TimeSpan.FromMilliseconds(300);

    /// <summary>Lower bound applied to the debounce window (50 ms).</summary>
    public static readonly TimeSpan MinimumDebounce = TimeSpan.FromMilliseconds(50);

    private readonly object _sync = new object();
    private readonly bool _systemHooked;
    private Timer? _timer;
    private bool _availabilitySignaled;
    private bool _signaledAvailable;
    private int _disposed;

    /// <summary>Creates a watcher subscribed to the OS network change notifications.</summary>
    /// <param name="debounce">Debounce window; defaults to <see cref="DefaultDebounce"/> and is clamped to at least <see cref="MinimumDebounce"/>.</param>
    public StreamNetworkWatcher(TimeSpan? debounce = null)
        : this(debounce, hookSystemEvents: true)
    {
    }

    internal StreamNetworkWatcher(TimeSpan? debounce, bool hookSystemEvents)
    {
        TimeSpan value = debounce ?? DefaultDebounce;
        Debounce = value < MinimumDebounce ? MinimumDebounce : value;
        _timer = new Timer(OnTimer, null, Timeout.Infinite, Timeout.Infinite);

        if (hookSystemEvents)
        {
            try
            {
                NetworkChange.NetworkAvailabilityChanged += OnSystemAvailabilityChanged;
                NetworkChange.NetworkAddressChanged += OnSystemAddressChanged;
                _systemHooked = true;
            }
            catch (Exception ex) when (ex is PlatformNotSupportedException || ex is NetworkInformationException)
            {
                // Unsupported platform: the watcher still works through NotifyNetworkChanged.
                UnhookSystemEvents();
            }
        }
    }

    /// <summary>Raised (debounced) when the network becomes available or a local address changes while available.</summary>
    public event Action? NetworkChanged;

    /// <summary>Raised (debounced) with the latest availability when an availability notification was part of the burst.</summary>
    public event Action<bool>? AvailabilityChanged;

    /// <summary>Effective debounce window.</summary>
    public TimeSpan Debounce { get; }

    /// <summary>Current OS network availability.</summary>
    public bool IsNetworkAvailable => NetworkInterface.GetIsNetworkAvailable();

    /// <summary>
    /// Injects a network change notification (goes through the debounce like an OS notification). Intended for
    /// deterministic tests and for hosts that receive connectivity signals from another source.
    /// </summary>
    public void NotifyNetworkChanged(bool isAvailable = true) => Signal(availability: isAvailable);

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        if (_systemHooked)
        {
            UnhookSystemEvents();
        }

        Timer? timer;
        lock (_sync)
        {
            timer = _timer;
            _timer = null;
        }

        timer?.Dispose();
        NetworkChanged = null;
        AvailabilityChanged = null;
    }

    private void OnSystemAvailabilityChanged(object? sender, NetworkAvailabilityEventArgs e) => Signal(e.IsAvailable);

    private void OnSystemAddressChanged(object? sender, EventArgs e) => Signal(availability: null);

    private void Signal(bool? availability)
    {
        lock (_sync)
        {
            if (_timer == null)
            {
                return;
            }

            if (availability.HasValue)
            {
                _availabilitySignaled = true;
                _signaledAvailable = availability.Value;
            }

            // Restart the window on every notification so a burst collapses into one callback.
            _timer.Change(Debounce, Timeout.InfiniteTimeSpan);
        }
    }

    private void OnTimer(object? state)
    {
        bool availabilitySignaled;
        bool available;
        lock (_sync)
        {
            if (_timer == null)
            {
                return;
            }

            availabilitySignaled = _availabilitySignaled;
            available = _signaledAvailable;
            _availabilitySignaled = false;
        }

        if (!availabilitySignaled)
        {
            try
            {
                available = NetworkInterface.GetIsNetworkAvailable();
            }
            catch (Exception)
            {
                available = true;
            }
        }

        if (Volatile.Read(ref _disposed) != 0)
        {
            return;
        }

        if (availabilitySignaled)
        {
            Action<bool>? availabilityHandler = AvailabilityChanged;
            if (availabilityHandler != null)
            {
                try
                {
                    availabilityHandler(available);
                }
                catch (Exception)
                {
                    // Never let a handler crash the timer thread.
                }
            }
        }

        if (available)
        {
            Action? changed = NetworkChanged;
            if (changed != null)
            {
                try
                {
                    changed();
                }
                catch (Exception)
                {
                    // Never let a handler crash the timer thread.
                }
            }
        }
    }

    private void UnhookSystemEvents()
    {
        try
        {
            NetworkChange.NetworkAvailabilityChanged -= OnSystemAvailabilityChanged;
            NetworkChange.NetworkAddressChanged -= OnSystemAddressChanged;
        }
        catch (Exception)
        {
            // Best-effort.
        }
    }
}
