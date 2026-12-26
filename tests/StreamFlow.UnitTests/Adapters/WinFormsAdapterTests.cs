using System;
using System.ComponentModel;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using System.Windows.Forms;
using StreamFlow.Abstractions;
using StreamFlow.Client;
using StreamFlow.Client.WinForms;
using StreamFlow.UnitTests.Infrastructure;
using Xunit;

namespace StreamFlow.UnitTests.Adapters;

public sealed class WinFormsAdapterTests
{
    private static readonly CoalescedBatch NonEmptyBatch =
        new(new[] { Envelopes.Create(StreamOp.Upsert) }, null, null, null, null);

    [Fact]
    public void ApplyBatchSafely_CallsBeginAndEndExactlyOnceAroundApply()
    {
        var target = new RecordingTarget();
        int applied = 0;

        WinFormsStreamAdapter.ApplyBatchSafely(target, NonEmptyBatch, batch =>
        {
            Assert.Same(NonEmptyBatch, batch);
            Assert.Equal(1, target.BeginCount);
            Assert.Equal(0, target.EndCount);
            applied++;
        });

        Assert.Equal(1, applied);
        Assert.Equal(1, target.BeginCount);
        Assert.Equal(1, target.EndCount);
        Assert.Equal("BE", target.Log);
    }

    [Fact]
    public void ApplyBatchSafely_StillCallsEndUpdateWhenApplyThrows()
    {
        var target = new RecordingTarget();

        InvalidOperationException ex = Assert.Throws<InvalidOperationException>(() =>
            WinFormsStreamAdapter.ApplyBatchSafely(target, NonEmptyBatch, _ => throw new InvalidOperationException("grid exploded")));

        Assert.Equal("grid exploded", ex.Message);
        Assert.Equal(1, target.BeginCount);
        Assert.Equal(1, target.EndCount);
    }

    [Fact]
    public void ApplyBatchSafely_ValidatesArguments()
    {
        var target = new RecordingTarget();

        Assert.Throws<ArgumentNullException>(() => WinFormsStreamAdapter.ApplyBatchSafely(null!, NonEmptyBatch, _ => { }));
        Assert.Throws<ArgumentNullException>(() => WinFormsStreamAdapter.ApplyBatchSafely(target, null!, _ => { }));
        Assert.Throws<ArgumentNullException>(() => WinFormsStreamAdapter.ApplyBatchSafely(target, NonEmptyBatch, null!));
        Assert.Equal(0, target.BeginCount);
    }

    [Fact]
    public void DelegateBatchUpdateTarget_InvokesDelegates()
    {
        int begin = 0;
        int end = 0;
        var target = new DelegateBatchUpdateTarget(() => begin++, () => end++);

        target.BeginUpdate();
        target.EndUpdate();

        Assert.Equal(1, begin);
        Assert.Equal(1, end);
        Assert.Throws<ArgumentNullException>(() => new DelegateBatchUpdateTarget(null!, () => { }));
        Assert.Throws<ArgumentNullException>(() => new DelegateBatchUpdateTarget(() => { }, null!));
    }

    [Fact]
    public void ControlLayoutBatchTarget_DefersLayoutUntilEndUpdate()
    {
        StaThread.Run(() =>
        {
            using var panel = new Panel();
            int layouts = 0;
            panel.Layout += (_, _) => layouts++;
            var target = new ControlLayoutBatchTarget(panel);

            target.BeginUpdate();
            panel.PerformLayout();
            Assert.Equal(0, layouts);

            target.EndUpdate();
            Assert.True(layouts >= 1);
            Assert.Throws<ArgumentNullException>(() => new ControlLayoutBatchTarget(null!));
        });
    }

    [Fact]
    public void BindingSourceBatchTarget_SilencesNotificationsAndResetsOnce_NestedRefCounted()
    {
        StaThread.Run(() =>
        {
            var list = new BindingList<string> { "a" };
            using var source = new BindingSource { DataSource = list };
            int resets = 0;
            int itemAdded = 0;
            source.ListChanged += (_, e) =>
            {
                if (e.ListChangedType == ListChangedType.Reset)
                {
                    resets++;
                }
                else if (e.ListChangedType == ListChangedType.ItemAdded)
                {
                    itemAdded++;
                }
            };

            var target = new BindingSourceBatchTarget(source);
            target.EndUpdate(); // unbalanced end is a no-op
            Assert.True(source.RaiseListChangedEvents);
            Assert.Equal(0, resets);

            target.BeginUpdate();
            target.BeginUpdate();
            Assert.False(source.RaiseListChangedEvents);
            list.Add("b");
            list.Add("c");

            target.EndUpdate();
            Assert.False(source.RaiseListChangedEvents);
            Assert.Equal(0, resets);

            target.EndUpdate();
            Assert.True(source.RaiseListChangedEvents);
            Assert.Equal(1, resets);
            Assert.Equal(0, itemAdded);
            Assert.Equal(3, source.Count);
        });
    }

    [Fact]
    public void Adapter_AppliesFlushedBatchOnUiThreadWithOneBeginEndPair_AndDetachesOnDispose()
    {
        StaThread.Run(() =>
        {
            using var panel = new Panel();
            _ = panel.Handle; // force handle creation on this STA thread
            using var buffer = new StreamCoalescingBuffer(new StreamCoalescingOptions { AutoStartTimer = false });
            var target = new RecordingTarget();
            int applied = 0;
            using var adapter = new WinFormsStreamAdapter(panel, target, buffer, _ => applied++);

            buffer.Enqueue(Envelopes.Create(StreamOp.Upsert, key: "a", version: 1));
            buffer.Enqueue(Envelopes.Create(StreamOp.Upsert, key: "b", version: 1));
            buffer.FlushNow();

            Assert.Equal(1, applied);
            Assert.Equal(1, target.BeginCount);
            Assert.Equal(1, target.EndCount);

            // Empty flushes never touch the target.
            buffer.FlushNow();
            Assert.Equal(1, target.BeginCount);

            adapter.Dispose();
            Assert.True(adapter.IsDisposed);
            buffer.Enqueue(Envelopes.Create(StreamOp.Upsert, key: "c", version: 1));
            buffer.FlushNow();
            Assert.Equal(1, applied);
        });
    }

    [Fact]
    public void Adapter_MarshalsBackgroundFlushToUiThread()
    {
        StaThread.Run(() =>
        {
            using var panel = new Panel();
            _ = panel.Handle;
            int uiThreadId = Environment.CurrentManagedThreadId;
            using var buffer = new StreamCoalescingBuffer(new StreamCoalescingOptions { AutoStartTimer = false });
            var target = new RecordingTarget();
            int appliedThreadId = 0;
            using var adapter = new WinFormsStreamAdapter(panel, target, buffer, _ => appliedThreadId = Environment.CurrentManagedThreadId);

            buffer.Enqueue(Envelopes.Create(StreamOp.Upsert));
            Task flush = Task.Run(() => buffer.FlushNow());

            var sw = Stopwatch.StartNew();
            while ((appliedThreadId == 0 || !flush.IsCompleted) && sw.Elapsed < TimeSpan.FromSeconds(10))
            {
                Application.DoEvents();
                Thread.Sleep(5);
            }

            Assert.True(flush.IsCompletedSuccessfully);
            Assert.Equal(uiThreadId, appliedThreadId);
            Assert.Equal(1, target.BeginCount);
            Assert.Equal(1, target.EndCount);
        });
    }

    [Fact]
    public void Adapter_IgnoresBatchesWithoutHandle_AndDisposesWithControl()
    {
        StaThread.Run(() =>
        {
            var panel = new Panel();
            using var buffer = new StreamCoalescingBuffer(new StreamCoalescingOptions { AutoStartTimer = false });
            var target = new RecordingTarget();
            var adapter = new WinFormsStreamAdapter(panel, target, buffer, _ => { });

            buffer.Enqueue(Envelopes.Create(StreamOp.Upsert));
            buffer.FlushNow();
            Assert.Equal(0, target.BeginCount);

            panel.Dispose();
            Assert.True(adapter.IsDisposed);
        });
    }

    [Fact]
    public void Adapter_FormClosedDetaches()
    {
        StaThread.Run(() =>
        {
            using var form = new Form { ShowInTaskbar = false, WindowState = FormWindowState.Minimized };
            using var buffer = new StreamCoalescingBuffer(new StreamCoalescingOptions { AutoStartTimer = false });
            var adapter = new WinFormsStreamAdapter(form, new RecordingTarget(), buffer, _ => { });

            form.Show();
            form.Close();

            Assert.True(adapter.IsDisposed);
        });
    }

    private sealed class RecordingTarget : IBatchUpdateTarget
    {
        public int BeginCount { get; private set; }

        public int EndCount { get; private set; }

        public string Log { get; private set; } = string.Empty;

        public void BeginUpdate()
        {
            BeginCount++;
            Log += "B";
        }

        public void EndUpdate()
        {
            EndCount++;
            Log += "E";
        }
    }
}
