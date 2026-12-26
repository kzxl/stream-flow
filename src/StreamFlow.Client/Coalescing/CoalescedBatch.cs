using System;
using System.Collections.Generic;
using System.Collections.ObjectModel;
using StreamFlow.Abstractions;

namespace StreamFlow.Client;

/// <summary>
/// Immutable snapshot of coalesced stream changes produced by <see cref="StreamCoalescingBuffer.FlushNow"/>.
/// </summary>
public sealed class CoalescedBatch
{
    /// <summary>A batch with no changes.</summary>
    public static readonly CoalescedBatch Empty = new CoalescedBatch(null, null, null, null, null);

    public CoalescedBatch(
        IEnumerable<StreamEnvelope>? upserts,
        IEnumerable<StreamEnvelope>? patches,
        IEnumerable<StreamEnvelope>? deletes,
        IEnumerable<StreamEnvelope>? signals,
        IEnumerable<string>? resyncTopics)
    {
        Upserts = Freeze(upserts);
        Patches = Freeze(patches);
        Deletes = Freeze(deletes);
        Signals = Freeze(signals);
        ResyncTopics = Freeze(resyncTopics);
    }

    /// <summary>Latest pending <see cref="StreamOp.Upsert"/> per <c>(topic, key)</c>.</summary>
    public IReadOnlyList<StreamEnvelope> Upserts { get; }

    /// <summary>Latest pending <see cref="StreamOp.Patch"/> per <c>(topic, key)</c>.</summary>
    public IReadOnlyList<StreamEnvelope> Patches { get; }

    /// <summary>Latest pending <see cref="StreamOp.Delete"/> per <c>(topic, key)</c>.</summary>
    public IReadOnlyList<StreamEnvelope> Deletes { get; }

    /// <summary>All <see cref="StreamOp.Signal"/> envelopes in arrival order.</summary>
    public IReadOnlyList<StreamEnvelope> Signals { get; }

    /// <summary>Distinct topics requiring a snapshot reload, in first-arrival order.</summary>
    public IReadOnlyList<string> ResyncTopics { get; }

    /// <summary><see langword="true"/> when the batch carries no changes.</summary>
    public bool IsEmpty =>
        Upserts.Count == 0 && Patches.Count == 0 && Deletes.Count == 0 && Signals.Count == 0 && ResyncTopics.Count == 0;

    private static IReadOnlyList<T> Freeze<T>(IEnumerable<T>? items)
    {
        if (items == null)
        {
            return Array.Empty<T>();
        }

        var list = new List<T>(items);
        return list.Count == 0 ? Array.Empty<T>() : new ReadOnlyCollection<T>(list);
    }
}
