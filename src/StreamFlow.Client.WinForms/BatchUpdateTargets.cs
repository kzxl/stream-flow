using System;
using System.Windows.Forms;

namespace StreamFlow.Client.WinForms;

/// <summary>
/// A UI surface that can defer repaint/layout/list-change notifications while a batch is applied.
/// </summary>
public interface IBatchUpdateTarget
{
    void BeginUpdate();

    void EndUpdate();
}

/// <summary>
/// <see cref="IBatchUpdateTarget"/> backed by delegates (e.g. <c>grid.BeginUpdate</c>/<c>grid.EndUpdate</c>).
/// </summary>
public sealed class DelegateBatchUpdateTarget : IBatchUpdateTarget
{
    private readonly Action _beginUpdate;
    private readonly Action _endUpdate;

    public DelegateBatchUpdateTarget(Action beginUpdate, Action endUpdate)
    {
        _beginUpdate = beginUpdate ?? throw new ArgumentNullException(nameof(beginUpdate));
        _endUpdate = endUpdate ?? throw new ArgumentNullException(nameof(endUpdate));
    }

    public void BeginUpdate() => _beginUpdate();

    public void EndUpdate() => _endUpdate();
}

/// <summary>
/// Suspends layout of a <see cref="Control"/> for the duration of a batch.
/// </summary>
public sealed class ControlLayoutBatchTarget : IBatchUpdateTarget
{
    private readonly Control _control;

    public ControlLayoutBatchTarget(Control control)
    {
        _control = control ?? throw new ArgumentNullException(nameof(control));
    }

    public void BeginUpdate() => _control.SuspendLayout();

    public void EndUpdate() => _control.ResumeLayout(performLayout: true);
}

/// <summary>
/// Silences <see cref="BindingSource"/> list-change notifications during a batch, then restores the previous
/// setting and issues a single <see cref="BindingSource.ResetBindings(bool)"/>. Nested calls are reference-counted.
/// </summary>
public sealed class BindingSourceBatchTarget : IBatchUpdateTarget
{
    private readonly BindingSource _bindingSource;
    private bool _previousRaiseListChangedEvents;
    private int _depth;

    public BindingSourceBatchTarget(BindingSource bindingSource)
    {
        _bindingSource = bindingSource ?? throw new ArgumentNullException(nameof(bindingSource));
    }

    public void BeginUpdate()
    {
        if (_depth++ == 0)
        {
            _previousRaiseListChangedEvents = _bindingSource.RaiseListChangedEvents;
            _bindingSource.RaiseListChangedEvents = false;
        }
    }

    public void EndUpdate()
    {
        if (_depth == 0)
        {
            return;
        }

        if (--_depth == 0)
        {
            _bindingSource.RaiseListChangedEvents = _previousRaiseListChangedEvents;
            _bindingSource.ResetBindings(metadataChanged: false);
        }
    }
}
