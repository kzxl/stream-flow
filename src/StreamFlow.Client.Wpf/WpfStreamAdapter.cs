using System;
using System.Threading;
using System.Windows;
using System.Windows.Threading;

namespace StreamFlow.Client.Wpf;

/// <summary>
/// Delivers <see cref="StreamCoalescingBuffer"/> batches to a WPF <see cref="Dispatcher"/> thread.
/// </summary>
/// <remarks>The adapter does not own (and never disposes) the buffer.</remarks>
public sealed class WpfStreamAdapter : IDisposable
{
    private readonly Dispatcher _dispatcher;
    private readonly StreamCoalescingBuffer _buffer;
    private readonly Action<CoalescedBatch> _applyBatch;
    private readonly DispatcherPriority _priority;
    private FrameworkElement? _element;
    private int _disposed;

    public WpfStreamAdapter(
        Dispatcher dispatcher,
        StreamCoalescingBuffer buffer,
        Action<CoalescedBatch> applyBatch,
        DispatcherPriority priority = DispatcherPriority.Background)
    {
        _dispatcher = dispatcher ?? throw new ArgumentNullException(nameof(dispatcher));
        _buffer = buffer ?? throw new ArgumentNullException(nameof(buffer));
        _applyBatch = applyBatch ?? throw new ArgumentNullException(nameof(applyBatch));
        _priority = priority;
        buffer.OnBatch += OnBatch;
    }

    /// <summary>
    /// Binds to <paramref name="element"/>'s dispatcher and disposes automatically when the element raises
    /// <see cref="FrameworkElement.Unloaded"/>.
    /// </summary>
    public WpfStreamAdapter(
        FrameworkElement element,
        StreamCoalescingBuffer buffer,
        Action<CoalescedBatch> applyBatch,
        DispatcherPriority priority = DispatcherPriority.Background)
        : this(GetDispatcher(element), buffer, applyBatch, priority)
    {
        _element = element;
        element.Unloaded += OnElementUnloaded;
    }

    /// <summary><see langword="true"/> once the adapter has been disposed.</summary>
    public bool IsDisposed => Volatile.Read(ref _disposed) != 0;

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        _buffer.OnBatch -= OnBatch;
        FrameworkElement? element = Interlocked.Exchange(ref _element, null);
        if (element == null)
        {
            return;
        }

        if (element.CheckAccess())
        {
            element.Unloaded -= OnElementUnloaded;
        }
        else if (!IsShutDown(element.Dispatcher))
        {
            element.Dispatcher.BeginInvoke(new Action(() => element.Unloaded -= OnElementUnloaded));
        }
    }

    private void OnBatch(CoalescedBatch batch)
    {
        if (IsDisposed || batch.IsEmpty || IsShutDown(_dispatcher))
        {
            return;
        }

        if (_dispatcher.CheckAccess())
        {
            ApplyOnDispatcher(batch);
            return;
        }

        try
        {
            _dispatcher.InvokeAsync(() => ApplyOnDispatcher(batch), _priority);
        }
        catch (InvalidOperationException) when (IsShutDown(_dispatcher))
        {
            // Dispatcher shut down between the guard and the marshal call.
        }
    }

    private void ApplyOnDispatcher(CoalescedBatch batch)
    {
        if (IsDisposed || IsShutDown(_dispatcher))
        {
            return;
        }

        _applyBatch(batch);
    }

    private void OnElementUnloaded(object sender, RoutedEventArgs e) => Dispose();

    private static bool IsShutDown(Dispatcher dispatcher) =>
        dispatcher.HasShutdownStarted || dispatcher.HasShutdownFinished;

    private static Dispatcher GetDispatcher(FrameworkElement element)
    {
        if (element == null)
        {
            throw new ArgumentNullException(nameof(element));
        }

        return element.Dispatcher;
    }
}
