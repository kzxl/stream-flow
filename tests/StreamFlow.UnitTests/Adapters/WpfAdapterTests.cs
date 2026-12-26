using System;
using System.Threading;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Threading;
using StreamFlow.Abstractions;
using StreamFlow.Client;
using StreamFlow.Client.Wpf;
using StreamFlow.UnitTests.Infrastructure;
using Xunit;

namespace StreamFlow.UnitTests.Adapters;

public sealed class WpfAdapterTests
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(10);

    [Fact]
    public void BackgroundFlush_IsMarshalledToDispatcherThread()
    {
        using var ui = new DispatcherThread();
        using var buffer = NewBuffer();
        using var applied = new ManualResetEventSlim();
        int appliedThreadId = 0;
        CoalescedBatch? appliedBatch = null;

        using var adapter = new WpfStreamAdapter(ui.Dispatcher, buffer, batch =>
        {
            appliedThreadId = Environment.CurrentManagedThreadId;
            appliedBatch = batch;
            applied.Set();
        }, DispatcherPriority.Normal);

        buffer.Enqueue(Envelopes.Create(StreamOp.Upsert));
        CoalescedBatch flushed = buffer.FlushNow();

        Assert.True(applied.Wait(Timeout));
        Assert.Equal(ui.ThreadId, appliedThreadId);
        Assert.NotEqual(Environment.CurrentManagedThreadId, appliedThreadId);
        Assert.Same(flushed, appliedBatch);
    }

    [Fact]
    public void FlushOnDispatcherThread_AppliesSynchronously()
    {
        using var ui = new DispatcherThread();
        using var buffer = NewBuffer();
        int applied = 0;
        using var adapter = new WpfStreamAdapter(ui.Dispatcher, buffer, _ => applied++);

        int appliedInline = ui.Dispatcher.Invoke(() =>
        {
            buffer.Enqueue(Envelopes.Create(StreamOp.Upsert));
            buffer.FlushNow();
            return applied;
        });

        Assert.Equal(1, appliedInline);
    }

    [Fact]
    public void DisposedAdapter_DoesNotApply()
    {
        using var ui = new DispatcherThread();
        using var buffer = NewBuffer();
        int applied = 0;
        var adapter = new WpfStreamAdapter(ui.Dispatcher, buffer, _ => Interlocked.Increment(ref applied));

        adapter.Dispose();
        adapter.Dispose();
        Assert.True(adapter.IsDisposed);

        buffer.Enqueue(Envelopes.Create(StreamOp.Upsert));
        buffer.FlushNow();
        ui.Dispatcher.Invoke(() => { }, DispatcherPriority.ApplicationIdle);

        Assert.Equal(0, Volatile.Read(ref applied));
    }

    [Fact]
    public void ShutDownDispatcher_IsIgnoredWithoutThrowing()
    {
        var ui = new DispatcherThread();
        Dispatcher dispatcher = ui.Dispatcher;
        ui.Dispose();
        Assert.True(dispatcher.HasShutdownFinished);

        using var buffer = NewBuffer();
        int applied = 0;
        using var adapter = new WpfStreamAdapter(dispatcher, buffer, _ => applied++);

        buffer.Enqueue(Envelopes.Create(StreamOp.Upsert));
        buffer.FlushNow();

        Assert.Equal(0, applied);
    }

    [Fact]
    public void ElementUnloaded_DisposesAdapter()
    {
        using var ui = new DispatcherThread();
        using var buffer = NewBuffer();

        bool disposedAfterUnload = ui.Dispatcher.Invoke(() =>
        {
            var element = new Border();
            var adapter = new WpfStreamAdapter(element, buffer, _ => { });
            Assert.False(adapter.IsDisposed);
            element.RaiseEvent(new RoutedEventArgs(FrameworkElement.UnloadedEvent, element));
            return adapter.IsDisposed;
        });

        Assert.True(disposedAfterUnload);
    }

    [Fact]
    public void Constructor_ValidatesArguments()
    {
        using var buffer = NewBuffer();
        Assert.Throws<ArgumentNullException>(() => new WpfStreamAdapter((Dispatcher)null!, buffer, _ => { }));
        Assert.Throws<ArgumentNullException>(() => new WpfStreamAdapter((FrameworkElement)null!, buffer, _ => { }));
    }

    private static StreamCoalescingBuffer NewBuffer() => new(new StreamCoalescingOptions { AutoStartTimer = false });

    /// <summary>Dedicated STA thread running a WPF dispatcher loop; always shut down in <see cref="Dispose"/>.</summary>
    private sealed class DispatcherThread : IDisposable
    {
        private readonly Thread _thread;
        private bool _disposed;

        public DispatcherThread()
        {
            Dispatcher? dispatcher = null;
            using var ready = new ManualResetEventSlim();
            _thread = new Thread(() =>
            {
                dispatcher = Dispatcher.CurrentDispatcher;
                ready.Set();
                Dispatcher.Run();
            });
            _thread.SetApartmentState(ApartmentState.STA);
            _thread.IsBackground = true;
            _thread.Start();
            if (!ready.Wait(Timeout))
            {
                throw new TimeoutException("Dispatcher thread did not start.");
            }

            Dispatcher = dispatcher!;
            ThreadId = _thread.ManagedThreadId;
        }

        public Dispatcher Dispatcher { get; }

        public int ThreadId { get; }

        public void Dispose()
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;
            if (!Dispatcher.HasShutdownStarted)
            {
                Dispatcher.InvokeShutdown();
            }

            _thread.Join(Timeout);
        }
    }
}
