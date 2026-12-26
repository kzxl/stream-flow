using System;
#if NET462
using System.Collections.Generic;
using System.Net;
#endif

namespace StreamFlow.Client;

/// <summary>
/// Outcome of <see cref="Net462HttpHardening.EnsureHostDefaults(Uri, int)"/>.
/// </summary>
public sealed class HttpHardeningResult
{
    internal HttpHardeningResult(bool isLegacyFramework, bool tls12Added, int previousConnectionLimit, int connectionLimit)
    {
        IsLegacyFramework = isLegacyFramework;
        Tls12Added = tls12Added;
        PreviousConnectionLimit = previousConnectionLimit;
        ConnectionLimit = connectionLimit;
    }

    /// <summary><see langword="true"/> when compiled for <c>net462</c> and <c>ServicePointManager</c> settings were inspected.</summary>
    public bool IsLegacyFramework { get; }

    /// <summary><see langword="true"/> when TLS 1.2 had to be OR-ed into <c>ServicePointManager.SecurityProtocol</c>.</summary>
    public bool Tls12Added { get; }

    /// <summary>Service point connection limit before hardening; <c>-1</c> on modern TFMs (not applicable).</summary>
    public int PreviousConnectionLimit { get; }

    /// <summary>Service point connection limit after hardening; <c>-1</c> on modern TFMs (not applicable).</summary>
    public int ConnectionLimit { get; }
}

/// <summary>
/// Process-wide HTTP defaults required for long-lived SSE connections on .NET Framework 4.6.2.
/// </summary>
public static class Net462HttpHardening
{
    /// <summary>Watchdog multiplier applied to the server heartbeat interval.</summary>
    public const double WatchdogHeartbeatMultiplier = 2.5;

    /// <summary>Lower bound returned by <see cref="ComputeWatchdogTimeout(TimeSpan)"/>.</summary>
    public static readonly TimeSpan MinimumWatchdogTimeout = TimeSpan.FromMilliseconds(100);

#if NET462
    /// <summary>Upper bound of strongly retained service points.</summary>
    internal const int MaxRetainedServicePoints = 256;

    private static readonly object SecurityProtocolLock = new object();

    // ServicePointManager only holds service points weakly: an idle ServicePoint (e.g. during reconnect backoff) can be
    // collected and silently re-created with the default ConnectionLimit of 2. Keep hardened ones alive (bounded, FIFO).
    private static readonly object RetainLock = new object();
    private static readonly Dictionary<string, ServicePoint> RetainedServicePoints = new Dictionary<string, ServicePoint>(StringComparer.OrdinalIgnoreCase);
    private static readonly Queue<string> RetainOrder = new Queue<string>();

    /// <summary>Number of service points currently retained (test hook).</summary>
    internal static int RetainedServicePointCount
    {
        get
        {
            lock (RetainLock)
            {
                return RetainedServicePoints.Count;
            }
        }
    }

    /// <summary>Returns the retained service point for <paramref name="baseUri"/>'s authority, if any (test hook).</summary>
    internal static ServicePoint? GetRetainedServicePoint(Uri baseUri)
    {
        lock (RetainLock)
        {
            return RetainedServicePoints.TryGetValue(baseUri.GetLeftPart(UriPartial.Authority), out ServicePoint? sp) ? sp : null;
        }
    }

    private static void Retain(Uri baseUri, ServicePoint servicePoint)
    {
        string key = baseUri.GetLeftPart(UriPartial.Authority);
        lock (RetainLock)
        {
            if (RetainedServicePoints.ContainsKey(key))
            {
                RetainedServicePoints[key] = servicePoint;
                return;
            }

            while (RetainedServicePoints.Count >= MaxRetainedServicePoints && RetainOrder.Count > 0)
            {
                RetainedServicePoints.Remove(RetainOrder.Dequeue());
            }

            RetainedServicePoints[key] = servicePoint;
            RetainOrder.Enqueue(key);
        }
    }
#endif

    /// <summary>
    /// On <c>net462</c>: ORs <c>SecurityProtocolType.Tls12</c> into <c>ServicePointManager.SecurityProtocol</c>
    /// (preserving existing flags) and raises the service point connection limit for <paramref name="baseUri"/>
    /// to at least <paramref name="minConnectionLimit"/> (never lowering it). Also raises
    /// <c>ServicePointManager.DefaultConnectionLimit</c> to the same floor and strongly retains the hardened service point
    /// (bounded, keyed by authority) so an idle one cannot be collected and re-created with the default limit of 2
    /// during reconnect backoff. On modern TFMs this is a no-op.
    /// </summary>
    public static HttpHardeningResult EnsureHostDefaults(Uri baseUri, int minConnectionLimit = 16)
    {
        if (baseUri == null)
        {
            throw new ArgumentNullException(nameof(baseUri));
        }

        if (minConnectionLimit < 1)
        {
            throw new ArgumentOutOfRangeException(nameof(minConnectionLimit), "Connection limit must be at least 1.");
        }

#if NET462
        bool tlsAdded = false;
        lock (SecurityProtocolLock)
        {
            SecurityProtocolType current = ServicePointManager.SecurityProtocol;
            // Preserve OS-negotiated SystemDefault (0, added as an enum member in net47) so TLS 1.3 is not downgraded to TLS 1.2-only.
            if (current != 0 && (current & SecurityProtocolType.Tls12) == 0)
            {
                ServicePointManager.SecurityProtocol = current | SecurityProtocolType.Tls12;
                tlsAdded = true;
            }
        }

        // Service points created later (e.g. after an unretained one is collected) inherit this default.
        if (ServicePointManager.DefaultConnectionLimit < minConnectionLimit)
        {
            ServicePointManager.DefaultConnectionLimit = Math.Max(ServicePointManager.DefaultConnectionLimit, minConnectionLimit);
        }

        ServicePoint servicePoint = ServicePointManager.FindServicePoint(baseUri);
        int previous = servicePoint.ConnectionLimit;
        if (previous < minConnectionLimit)
        {
            servicePoint.ConnectionLimit = minConnectionLimit;
        }

        Retain(baseUri, servicePoint);

        return new HttpHardeningResult(true, tlsAdded, previous, servicePoint.ConnectionLimit);
#else
        return new HttpHardeningResult(false, false, -1, -1);
#endif
    }

    /// <summary>
    /// Returns <c>2.5 x <paramref name="heartbeatInterval"/></c>, never less than 100 ms.
    /// </summary>
    public static TimeSpan ComputeWatchdogTimeout(TimeSpan heartbeatInterval)
    {
        double ticks = heartbeatInterval.Ticks * WatchdogHeartbeatMultiplier;
        if (ticks >= TimeSpan.MaxValue.Ticks)
        {
            return TimeSpan.MaxValue;
        }

        TimeSpan timeout = TimeSpan.FromTicks((long)ticks);
        return timeout < MinimumWatchdogTimeout ? MinimumWatchdogTimeout : timeout;
    }
}
