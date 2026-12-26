using System;
using System.Threading;
using System.Windows.Forms;

namespace StreamFlow.Client.WinForms;

/// <summary>
/// Delivers <see cref="StreamCoalescingBuffer"/> batches to the WinForms UI thread, wrapping each batch in exactly one
/// <see cref="IBatchUpdateTarget.BeginUpdate"/>/<see cref="IBatchUpdateTarget.EndUpdate"/> pair.
/// </summary>
/// <remarks>The adapter does not own (and never disposes) the buffer.</remarks>
public sealed class WinFormsStreamAdapter : IDisposable
{
    private readonly Control _control;
    private readonly IBatchUpdateTarget _batchTarget;
    private readonly StreamCoalescingBuffer _buffer;
    private readonly Action<CoalescedBatch> _applyBatch;
    private readonly Form? _hookedForm;
    private int _disposed;

    public WinFormsStreamAdapter(
        Control control,
        IBatchUpdateTarget batchTarget,
        StreamCoalescingBuffer buffer,
        Action<CoalescedBatch> applyBatch,
        bool detachOnFormClosed = true)
    {
        _control = control ?? throw new ArgumentNullException(nameof(control));
        _batchTarget = batchTarget ?? throw new ArgumentNullException(nameof(batchTarget));
        _buffer = buffer ?? throw new ArgumentNullException(nameof(buffer));
        _applyBatch = applyBatch ?? throw new ArgumentNullException(nameof(applyBatch));

        if (detachOnFormClosed && control is Form form)
        {
            _hookedForm = form;
            form.FormClosed += OnFormClosed;
        }

        // A disposed control can never render again; always detach.
        control.Disposed += OnControlDisposed;
        buffer.OnBatch += OnBatch;
    }

    /// <summary><see langword="true"/> once the adapter has been disposed.</summary>
    public bool IsDisposed => Volatile.Read(ref _disposed) != 0;

    /// <summary>
    /// Applies <paramref name="batch"/> as <c>try { target.BeginUpdate(); applyBatch(batch); } finally { target.EndUpdate(); }</c>.
    /// </summary>
    public static void ApplyBatchSafely(IBatchUpdateTarget target, CoalescedBatch batch, Action<CoalescedBatch> applyBatch)
    {
        if (target == null)
        {
            throw new ArgumentNullException(nameof(target));
        }

        if (batch == null)
        {
            throw new ArgumentNullException(nameof(batch));
        }

        if (applyBatch == null)
        {
            throw new ArgumentNullException(nameof(applyBatch));
        }

        try
        {
            target.BeginUpdate();
            applyBatch(batch);
        }
        finally
        {
            target.EndUpdate();
        }
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        _buffer.OnBatch -= OnBatch;
        _control.Disposed -= OnControlDisposed;
        if (_hookedForm != null)
        {
            _hookedForm.FormClosed -= OnFormClosed;
        }
    }

    private void OnBatch(CoalescedBatch batch)
    {
        if (IsDisposed || batch.IsEmpty || !CanMarshal(_control))
        {
            return;
        }

        try
        {
            if (_control.InvokeRequired)
            {
                _control.BeginInvoke(new Action<CoalescedBatch>(ApplyOnUiThread), batch);
            }
            else
            {
                ApplyOnUiThread(batch);
            }
        }
        catch (ObjectDisposedException)
        {
            // Control was disposed between the guard and the marshal call.
        }
        catch (InvalidOperationException) when (!CanMarshal(_control))
        {
            // Handle was destroyed between the guard and the marshal call.
        }
    }

    private void ApplyOnUiThread(CoalescedBatch batch)
    {
        if (IsDisposed || !CanMarshal(_control))
        {
            return;
        }

        ApplyBatchSafely(_batchTarget, batch, _applyBatch);
    }

    private static bool CanMarshal(Control control) =>
        !control.IsDisposed && !control.Disposing && control.IsHandleCreated;

    private void OnFormClosed(object? sender, FormClosedEventArgs e) => Dispose();

    private void OnControlDisposed(object? sender, EventArgs e) => Dispose();
}
