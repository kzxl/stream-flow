using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO.Pipelines;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using StreamFlow.Abstractions;

namespace StreamFlow.Server;

/// <summary>
/// A single SSE connection: bounded outbound frame queue plus its topic subscriptions.
/// </summary>
/// <remarks>
/// Publishers only ever call <see cref="TryEnqueue"/>, which never blocks. When the queue is full the session is
/// marked overflowed and completed so the transport can emit a <c>resync</c> instruction and close.
/// </remarks>
public sealed class StreamSession : IStreamTransport, IDisposable
{
    private readonly Channel<SerializedStreamFrame> _channel;
    private readonly ConcurrentDictionary<string, byte> _topics = new(StringComparer.Ordinal);
    private readonly object _topicsGate = new();
    private PipeWriter? _output;
    private int _overflowed;
    private int _closed;

    public StreamSession(StreamAuthContext auth, int queueCapacity)
        : this(Guid.NewGuid().ToString("N"), auth, queueCapacity)
    {
    }

    public StreamSession(string connId, StreamAuthContext auth, int queueCapacity)
    {
        if (string.IsNullOrWhiteSpace(connId))
        {
            throw new ArgumentException("Connection id must not be null or whitespace.", nameof(connId));
        }

        ArgumentNullException.ThrowIfNull(auth);
        if (queueCapacity <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(queueCapacity), "Queue capacity must be greater than zero.");
        }

        ConnId = connId;
        Auth = auth;
        QueueCapacity = queueCapacity;
        CreatedAtUtc = DateTimeOffset.UtcNow;
        _channel = Channel.CreateBounded<SerializedStreamFrame>(new BoundedChannelOptions(queueCapacity)
        {
            FullMode = BoundedChannelFullMode.Wait,
            SingleReader = true,
            SingleWriter = false,
            AllowSynchronousContinuations = false
        });
    }

    /// <summary>Unique, unguessable connection id.</summary>
    public string ConnId { get; }

    /// <summary>Identity that owns the session.</summary>
    public StreamAuthContext Auth { get; }

    /// <summary>Owner user id (ordinal comparison).</summary>
    public string UserId => Auth.UserId;

    public DateTimeOffset CreatedAtUtc { get; }

    public int QueueCapacity { get; }

    /// <summary>Number of frames currently queued.</summary>
    public int QueuedCount => _channel.Reader.Count;

    /// <summary>Remaining queue slots (best effort under concurrency).</summary>
    public int AvailableCapacity => Math.Max(0, QueueCapacity - _channel.Reader.Count);

    /// <summary><see langword="true"/> once the queue overflowed; the client must resync.</summary>
    public bool IsOverflowed => Volatile.Read(ref _overflowed) != 0;

    /// <summary><see langword="true"/> once the session was completed or disposed.</summary>
    public bool IsClosed => Volatile.Read(ref _closed) != 0;

    /// <summary>Outbound frame reader consumed by the transport pump.</summary>
    public ChannelReader<SerializedStreamFrame> Reader => _channel.Reader;

    /// <summary>Topics this session is subscribed to.</summary>
    public ICollection<string> Topics => _topics.Keys;

    /// <inheritdoc />
    public string Name => "sse";

    /// <summary>
    /// Enqueues a frame without blocking. Returns <see langword="false"/> when the session is closed or overflowed;
    /// a full queue atomically marks the session overflowed and completes it.
    /// </summary>
    public bool TryEnqueue(SerializedStreamFrame frame)
    {
        ArgumentNullException.ThrowIfNull(frame);

        if (Volatile.Read(ref _overflowed) != 0 || Volatile.Read(ref _closed) != 0)
        {
            return false;
        }

        if (_channel.Writer.TryWrite(frame))
        {
            return true;
        }

        if (Volatile.Read(ref _closed) == 0 && Interlocked.CompareExchange(ref _overflowed, 1, 0) == 0)
        {
            _channel.Writer.TryComplete();
        }

        return false;
    }

    public bool TryAddTopic(string topic) => _topics.TryAdd(topic, 0);

    /// <summary>Number of topics this session is subscribed to.</summary>
    public int TopicCount => _topics.Count;

    /// <summary>
    /// Adds <paramref name="topic"/> unless the session already holds <paramref name="maxTopics"/> other topics.
    /// Returns <see langword="true"/> when the topic is (or already was) subscribed.
    /// </summary>
    public bool TryAddTopic(string topic, int maxTopics)
    {
        lock (_topicsGate)
        {
            if (_topics.ContainsKey(topic))
            {
                return true;
            }

            if (_topics.Count >= maxTopics)
            {
                return false;
            }

            return _topics.TryAdd(topic, 0);
        }
    }

    public bool TryRemoveTopic(string topic) => _topics.TryRemove(topic, out _);

    public bool IsSubscribed(string topic) => _topics.ContainsKey(topic);

    /// <summary>Attaches the response body used by <see cref="WriteFrameAsync"/>.</summary>
    public void AttachOutput(PipeWriter output) => _output = output ?? throw new ArgumentNullException(nameof(output));

    /// <inheritdoc />
    public async Task WriteFrameAsync(ArraySegment<byte> encodedFrame, CancellationToken ct = default)
    {
        PipeWriter output = _output ?? throw new InvalidOperationException("No output is attached to this session.");
        await output.WriteAsync(encodedFrame.AsMemory(), ct).ConfigureAwait(false);
    }

    /// <summary>Stops accepting frames. Already queued frames remain readable.</summary>
    public void Complete()
    {
        if (Interlocked.Exchange(ref _closed, 1) == 0)
        {
            _channel.Writer.TryComplete();
        }
    }

    public void Dispose()
    {
        Complete();
        _output = null;
    }
}
