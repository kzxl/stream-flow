using System;
using System.Net;
using System.Net.Http;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using StreamFlow.Server;
using StreamFlow.UnitTests.Infrastructure;
using Xunit;

namespace StreamFlow.UnitTests.Server;

public sealed class RateLimiterTests
{
    [Fact]
    public void TokenBucket_AllowsBurstThenRejectsWithRetryAfter()
    {
        var limiter = new TokenBucketRateLimiter(capacity: 3, tokensPerSecond: 1);

        for (int i = 0; i < 3; i++)
        {
            Assert.True(limiter.TryAcquire(out TimeSpan ok));
            Assert.Equal(TimeSpan.Zero, ok);
        }

        Assert.False(limiter.TryAcquire(out TimeSpan retryAfter));
        Assert.True(retryAfter > TimeSpan.Zero);
        Assert.True(retryAfter <= TimeSpan.FromSeconds(1));
    }

    [Fact]
    public async Task TokenBucket_RefillsOverTime()
    {
        var limiter = new TokenBucketRateLimiter(capacity: 2, tokensPerSecond: 20);
        Assert.True(limiter.TryAcquire(out _));
        Assert.True(limiter.TryAcquire(out _));
        Assert.False(limiter.TryAcquire(out TimeSpan retryAfter));
        Assert.True(retryAfter <= TimeSpan.FromMilliseconds(60));

        await Task.Delay(TimeSpan.FromMilliseconds(250));

        Assert.True(limiter.TryAcquire(out _));
        Assert.True(limiter.AvailableTokens <= limiter.Capacity);
    }

    [Fact]
    public void TokenBucket_RequestLargerThanCapacity_ReportsFullRefillTime()
    {
        var limiter = new TokenBucketRateLimiter(capacity: 2, tokensPerSecond: 1);
        Assert.False(limiter.TryAcquire(out TimeSpan retryAfter, tokens: 5));
        Assert.True(retryAfter <= TimeSpan.FromSeconds(2));
        Assert.Equal(2, limiter.AvailableTokens, precision: 3);
    }

    [Fact]
    public void TokenBucket_ZeroRate_IsDisabled()
    {
        var limiter = new TokenBucketRateLimiter(capacity: 1, tokensPerSecond: 0);
        Assert.False(limiter.IsEnabled);
        for (int i = 0; i < 100; i++)
        {
            Assert.True(limiter.TryAcquire(out TimeSpan retryAfter));
            Assert.Equal(TimeSpan.Zero, retryAfter);
        }
    }

    [Fact]
    public void TokenBucket_RejectsInvalidCapacity()
    {
        Assert.Throws<ArgumentOutOfRangeException>(() => new TokenBucketRateLimiter(0, 1));
        Assert.Throws<ArgumentOutOfRangeException>(() => new KeyedRateLimiter(0, 1));
    }

    [Fact]
    public void TokenBucket_ConcurrentAcquire_NeverExceedsCapacity()
    {
        var limiter = new TokenBucketRateLimiter(capacity: 100, tokensPerSecond: 0.001);
        int granted = 0;
        Parallel.For(0, 1000, _ =>
        {
            if (limiter.TryAcquire(out TimeSpan _))
            {
                Interlocked.Increment(ref granted);
            }
        });

        Assert.Equal(100, granted);
    }

    [Fact]
    public void KeyedLimiter_IsolatesKeys_AndDisabledAlwaysAllows()
    {
        var limiter = new KeyedRateLimiter(capacity: 1, tokensPerSecond: 0.01);
        Assert.True(limiter.TryAcquire("a", out _));
        Assert.False(limiter.TryAcquire("a", out TimeSpan retryAfter));
        Assert.True(retryAfter > TimeSpan.Zero);
        Assert.True(limiter.TryAcquire("b", out _));
        Assert.Equal(2, limiter.Count);

        var disabled = new KeyedRateLimiter(capacity: 1, tokensPerSecond: 0);
        for (int i = 0; i < 50; i++)
        {
            Assert.True(disabled.TryAcquire("a", out _));
        }

        Assert.Equal(0, disabled.Count);
    }

    [Fact]
    public void KeyedLimiter_PruneIdle_RemovesOnlyFullBuckets()
    {
        var limiter = new KeyedRateLimiter(capacity: 2, tokensPerSecond: 0.001);
        // Each touch creates the bucket and consumes one token, so neither bucket is full.
        Assert.True(limiter.TryAcquire("used", out _));
        Assert.True(limiter.TryAcquire("other", out _));

        Assert.Equal(0, limiter.PruneIdle());
        Assert.Equal(2, limiter.Count);

        var refilling = new KeyedRateLimiter(capacity: 1, tokensPerSecond: 1_000_000);
        Assert.True(refilling.TryAcquire("k", out _));
        Thread.Sleep(5);
        Assert.Equal(1, refilling.PruneIdle());
        Assert.Equal(0, refilling.Count);
    }

    [Fact]
    public async Task TicketEndpoint_Returns429WithRetryAfterWhenRateLimited()
    {
        await using StreamFlowTestHost host = await StreamFlowTestHost.StartAsync(o =>
        {
            o.TicketRateLimitBurst = 2;
            o.TicketRateLimitPerMinute = 1;
        });
        using HttpClient alice = host.CreateClient("alice");
        using HttpClient bob = host.CreateClient("bob");

        for (int i = 0; i < 2; i++)
        {
            using HttpResponseMessage ok = await alice.PostAsync("/rt/ticket", null);
            Assert.Equal(HttpStatusCode.OK, ok.StatusCode);
        }

        using HttpResponseMessage limited = await alice.PostAsync("/rt/ticket", null);
        Assert.Equal(HttpStatusCode.TooManyRequests, limited.StatusCode);
        TimeSpan? delta = limited.Headers.RetryAfter?.Delta;
        Assert.True(delta.HasValue);
        Assert.True(delta.GetValueOrDefault() >= TimeSpan.FromSeconds(1));

        // Limits are per caller.
        using HttpResponseMessage other = await bob.PostAsync("/rt/ticket", null);
        Assert.Equal(HttpStatusCode.OK, other.StatusCode);
    }

    [Fact]
    public async Task SubsEndpoint_Returns429WithRetryAfterWhenRateLimited()
    {
        await using StreamFlowTestHost host = await StreamFlowTestHost.StartAsync(o =>
        {
            o.SubsRateLimitBurst = 2;
            o.SubsRateLimitPerMinute = 1;
        });
        using HttpClient alice = host.CreateClient("alice");

        for (int i = 0; i < 2; i++)
        {
            using HttpResponseMessage notFound = await alice.PostAsync("/rt/sessions/unknown/subs", Json("{\"add\":[\"orders\"]}"));
            Assert.Equal(HttpStatusCode.NotFound, notFound.StatusCode);
        }

        using HttpResponseMessage limited = await alice.PostAsync("/rt/sessions/unknown/subs", Json("{\"add\":[\"orders\"]}"));
        Assert.Equal(HttpStatusCode.TooManyRequests, limited.StatusCode);
        Assert.Contains("Retry-After", limited.Headers.ToString(), StringComparison.Ordinal);
        Assert.True(limited.Headers.RetryAfter?.Delta >= TimeSpan.FromSeconds(1));
    }

    [Fact]
    public async Task AnonymousCallers_AreLimitedByIp_AndZeroLimitDisables()
    {
        await using StreamFlowTestHost limitedHost = await StreamFlowTestHost.StartAsync(o =>
        {
            o.AllowAnonymous = true;
            o.TicketRateLimitBurst = 1;
            o.TicketRateLimitPerMinute = 1;
        });
        using HttpClient anonymous = limitedHost.CreateClient();
        using (HttpResponseMessage first = await anonymous.PostAsync("/rt/ticket", null))
        {
            Assert.Equal(HttpStatusCode.OK, first.StatusCode);
        }

        using (HttpResponseMessage second = await anonymous.PostAsync("/rt/ticket", null))
        {
            Assert.Equal(HttpStatusCode.TooManyRequests, second.StatusCode);
        }

        await using StreamFlowTestHost unlimitedHost = await StreamFlowTestHost.StartAsync(o =>
        {
            o.TicketRateLimitBurst = 1;
            o.TicketRateLimitPerMinute = 0;
        });
        using HttpClient alice = unlimitedHost.CreateClient("alice");
        for (int i = 0; i < 25; i++)
        {
            using HttpResponseMessage ok = await alice.PostAsync("/rt/ticket", null);
            Assert.Equal(HttpStatusCode.OK, ok.StatusCode);
        }
    }

    private static StringContent Json(string body) => new(body, Encoding.UTF8, "application/json");
}
