using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using StreamFlow.Abstractions;
using StreamFlow.Demo.Server;
using StreamFlow.Server;

const string Topic = "orders";
const string DefaultUrl = "http://127.0.0.1:5188";
const int StaleEvery = 100;
const int YieldEvery = 200;

WebApplicationBuilder builder = WebApplication.CreateBuilder(args);

// `--urls`, ASPNETCORE_URLS, and URLS all surface as the "urls" key; fall back to loopback only when none is set.
if (string.IsNullOrWhiteSpace(builder.Configuration["urls"]))
{
    builder.WebHost.UseUrls(DefaultUrl);
}

builder.Services.AddStreamFlow(o =>
{
    o.AllowAnonymous = true;
    o.HeartbeatInterval = TimeSpan.FromSeconds(10);
    o.RingBufferCapacity = 2048;
    o.SessionQueueCapacity = 1024;
    o.SubsRateLimitPerMinute = 600;
    o.SubsRateLimitBurst = 200;
    o.TicketRateLimitPerMinute = 600;
    o.TicketRateLimitBurst = 200;
});
builder.Services.AddSingleton<DemoOrderStore>();

WebApplication app = builder.Build();

app.UseDefaultFiles();
app.UseStaticFiles();
app.MapStreamFlow("/rt");

// Serializes mutate+publish pairs so version order matches seq order, and keeps snapshot rows consistent with the cursor.
var publishGate = new SemaphoreSlim(1, 1);

DemoEndpoints.Map(app, publishGate, Topic, StaleEvery, YieldEvery);

app.Run();

/// <summary>Demo-only HTTP endpoints driving the <c>orders</c> topic.</summary>
internal static class DemoEndpoints
{
    public static void Map(WebApplication app, SemaphoreSlim gate, string topic, int staleEvery, int yieldEvery)
    {
        RouteGroupBuilder api = app.MapGroup("/api/demo");

        api.MapGet("/snapshot", async (DemoOrderStore store, StreamBroker broker, CancellationToken ct) =>
        {
            await gate.WaitAsync(ct).ConfigureAwait(false);
            try
            {
                StreamCursor cursor = broker.GetTopicCursor(topic);
                return Results.Ok(new SnapshotResponse(topic, cursor.Epoch, cursor.Seq, store.GetSnapshot()));
            }
            finally
            {
                gate.Release();
            }
        });

        api.MapPost("/burst", async (DemoOrderStore store, StreamBroker broker, int? count, int? keys, CancellationToken ct) =>
        {
            int total = Math.Clamp(count ?? 2000, 1, 10_000);
            int keySpan = Math.Clamp(keys ?? DemoOrderStore.RowCount, 1, DemoOrderStore.RowCount);
            int staleSent = 0;
            var stopwatch = Stopwatch.StartNew();

            for (int i = 0; i < total; i++)
            {
                bool stale = (i % staleEvery) == staleEvery - 1;
                await PublishMutationAsync(store, broker, gate, topic, i % keySpan, stale, ct).ConfigureAwait(false);
                if (stale)
                {
                    staleSent++;
                }

                if ((i + 1) % yieldEvery == 0)
                {
                    // Let SSE pumps drain between slices so a single burst never overflows a session queue.
                    await Task.Delay(1, ct).ConfigureAwait(false);
                }
            }

            stopwatch.Stop();
            StreamCursor cursor = broker.GetTopicCursor(topic);
            return Results.Ok(new BurstResponse(total, staleSent, Math.Round(stopwatch.Elapsed.TotalMilliseconds, 2), cursor.Epoch, cursor.Seq));
        });

        api.MapPost("/gap", async (DemoOrderStore store, StreamBroker broker, int? count, CancellationToken ct) =>
        {
            int total = Math.Clamp(count ?? 50, 1, 10_000);
            for (int i = 0; i < total; i++)
            {
                await PublishMutationAsync(store, broker, gate, topic, i, stale: false, ct).ConfigureAwait(false);
            }

            StreamCursor cursor = broker.GetTopicCursor(topic);
            return Results.Ok(new GapResponse(total, cursor.Epoch, cursor.Seq));
        });

        api.MapPost("/reset-epoch", async (StreamBroker broker, CancellationToken ct) =>
        {
            await gate.WaitAsync(ct).ConfigureAwait(false);
            try
            {
                StreamCursor cursor = broker.ResetTopicEpoch(topic);
                return Results.Ok(new CursorResponse(cursor.Epoch, cursor.Seq));
            }
            finally
            {
                gate.Release();
            }
        });

        api.MapGet("/metrics", (StreamFlowMetrics metrics) => Results.Ok(metrics.Snapshot()));
    }

    private static async Task PublishMutationAsync(
        DemoOrderStore store,
        StreamBroker broker,
        SemaphoreSlim gate,
        string topic,
        int keyIndex,
        bool stale,
        CancellationToken ct)
    {
        await gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            DemoMutation mutation = store.ApplyMutation(keyIndex, stale);
            var request = new StreamPublishRequest(
                topic,
                mutation.Op,
                key: mutation.Key,
                version: mutation.Version,
                origin: "demo",
                payloadJson: mutation.PayloadJson,
                timestampUtc: DateTimeOffset.UtcNow);
            await broker.PublishAsync(request, ct).ConfigureAwait(false);
        }
        finally
        {
            gate.Release();
        }
    }

    private sealed record SnapshotResponse(string Topic, string Epoch, long Seq, IReadOnlyList<DemoOrder> Rows);

    private sealed record BurstResponse(int Published, int StaleSent, double ElapsedMs, string Epoch, long Seq);

    private sealed record GapResponse(int Published, string Epoch, long Seq);

    private sealed record CursorResponse(string Epoch, long Seq);
}
