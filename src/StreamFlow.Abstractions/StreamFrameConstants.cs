namespace StreamFlow.Abstractions;

/// <summary>
/// Shared SSE event names, header keys, and default protocol constants.
/// </summary>
public static class StreamFrameConstants
{
    public const string ConnectedEvent = "connected";
    public const string SignalEvent = "signal";
    public const string UpsertEvent = "upsert";
    public const string PatchEvent = "patch";
    public const string DeleteEvent = "delete";
    public const string ResyncEvent = "resync";

    public const string LastEventIdHeader = "Last-Event-ID";
    public const string OriginHeader = "X-StreamFlow-Origin";
    public const string AccelBufferingHeader = "X-Accel-Buffering";
    public const string EventStreamContentType = "text/event-stream; charset=utf-8";
    public const string DefaultRoutePrefix = "/rt";
    public const string HeartbeatLine = ":ping\n\n";

    public static string ToEventName(StreamOp op) => op switch
    {
        StreamOp.Signal => SignalEvent,
        StreamOp.Upsert => UpsertEvent,
        StreamOp.Patch => PatchEvent,
        StreamOp.Delete => DeleteEvent,
        StreamOp.Resync => ResyncEvent,
        _ => "message"
    };

    public static bool TryParseOp(string? value, out StreamOp op)
    {
        switch (value)
        {
            case SignalEvent:
            case "Signal":
                op = StreamOp.Signal;
                return true;
            case UpsertEvent:
            case "Upsert":
                op = StreamOp.Upsert;
                return true;
            case PatchEvent:
            case "Patch":
                op = StreamOp.Patch;
                return true;
            case DeleteEvent:
            case "Delete":
                op = StreamOp.Delete;
                return true;
            case ResyncEvent:
            case "Resync":
                op = StreamOp.Resync;
                return true;
            case "heartbeat":
            case "Heartbeat":
                op = StreamOp.Heartbeat;
                return true;
            default:
                op = StreamOp.Signal;
                return false;
        }
    }
}
