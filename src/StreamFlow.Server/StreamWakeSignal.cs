using System;
using System.Threading;
using System.Threading.Tasks;
using StreamFlow.Abstractions;

namespace StreamFlow.Server;

/// <summary>
/// Coalesced wake-up signal: any number of <see cref="Notify"/> calls before a wait release at most one waiter.
/// </summary>
public sealed class StreamWakeSignal : IStreamWakeSignal, IDisposable
{
    private readonly SemaphoreSlim _semaphore = new(0, 1);

    /// <inheritdoc />
    public void Notify()
    {
        if (_semaphore.CurrentCount != 0)
        {
            return;
        }

        try
        {
            _semaphore.Release();
        }
        catch (SemaphoreFullException)
        {
            // Another thread signalled concurrently; the wake-up is already pending.
        }
        catch (ObjectDisposedException)
        {
            // Shutting down.
        }
    }

    /// <inheritdoc />
    public Task<bool> WaitAsync(TimeSpan timeout, CancellationToken ct = default) => _semaphore.WaitAsync(timeout, ct);

    public void Dispose() => _semaphore.Dispose();
}
