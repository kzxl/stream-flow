using System;
using System.Net;
using StreamFlow.Client;
using Xunit;

namespace StreamFlow.Net462Tests;

/// <summary>Mutates process-wide <see cref="ServicePointManager"/> state; tests in this class run sequentially.</summary>
public sealed class Net462HttpHardeningTests
{
    [Fact]
    public void EnsureHostDefaults_EnablesTls12AndRaisesConnectionLimit()
    {
        var uri = new Uri("http://hardening-raise.invalid/");
        ServicePointManager.FindServicePoint(uri).ConnectionLimit = 2;

        HttpHardeningResult result = Net462HttpHardening.EnsureHostDefaults(uri, 16);

        Assert.True(result.IsLegacyFramework);
        Assert.NotEqual((SecurityProtocolType)0, ServicePointManager.SecurityProtocol & SecurityProtocolType.Tls12);
        Assert.Equal(2, result.PreviousConnectionLimit);
        Assert.Equal(16, result.ConnectionLimit);
        Assert.True(ServicePointManager.FindServicePoint(uri).ConnectionLimit >= 16);
    }

    [Fact]
    public void EnsureHostDefaults_NeverLowersHigherLimit()
    {
        var uri = new Uri("http://hardening-keep.invalid/");
        ServicePointManager.FindServicePoint(uri).ConnectionLimit = 64;

        HttpHardeningResult result = Net462HttpHardening.EnsureHostDefaults(uri, 16);

        Assert.Equal(64, result.PreviousConnectionLimit);
        Assert.Equal(64, result.ConnectionLimit);
        Assert.Equal(64, ServicePointManager.FindServicePoint(uri).ConnectionLimit);
    }

    [Fact]
    public void EnsureHostDefaults_OrsTls12PreservingExistingFlags()
    {
        SecurityProtocolType original = ServicePointManager.SecurityProtocol;
        try
        {
            ServicePointManager.SecurityProtocol = SecurityProtocolType.Tls11;

            HttpHardeningResult result = Net462HttpHardening.EnsureHostDefaults(new Uri("http://hardening-tls.invalid/"));

            Assert.True(result.Tls12Added);
            Assert.Equal(SecurityProtocolType.Tls11 | SecurityProtocolType.Tls12, ServicePointManager.SecurityProtocol);

            HttpHardeningResult again = Net462HttpHardening.EnsureHostDefaults(new Uri("http://hardening-tls.invalid/"));
            Assert.False(again.Tls12Added);
        }
        finally
        {
            ServicePointManager.SecurityProtocol = original;
        }
    }

    [Fact]
    public void EnsureHostDefaults_RaisesDefaultConnectionLimit_NeverLowersIt()
    {
        int original = ServicePointManager.DefaultConnectionLimit;
        try
        {
            ServicePointManager.DefaultConnectionLimit = 2;
            Net462HttpHardening.EnsureHostDefaults(new Uri("http://hardening-default.invalid/"), 24);
            Assert.True(ServicePointManager.DefaultConnectionLimit >= 24);

            ServicePointManager.DefaultConnectionLimit = 100;
            Net462HttpHardening.EnsureHostDefaults(new Uri("http://hardening-default.invalid/"), 24);
            Assert.Equal(100, ServicePointManager.DefaultConnectionLimit);
        }
        finally
        {
            ServicePointManager.DefaultConnectionLimit = original;
        }
    }

    [Fact]
    public void EnsureHostDefaults_StronglyRetainsHardenedServicePoint_AcrossGc()
    {
        int originalDefault = ServicePointManager.DefaultConnectionLimit;
        try
        {
            var uri = new Uri("http://hardening-retain.invalid:8123/some/path?x=1");
            ServicePoint hardened = ServicePointManager.FindServicePoint(uri);
            hardened.ConnectionLimit = 2;
            Net462HttpHardening.EnsureHostDefaults(uri, 20);

            ServicePoint? retained = Net462HttpHardening.GetRetainedServicePoint(new Uri("http://hardening-retain.invalid:8123/other"));
            Assert.Same(hardened, retained);
            var weak = new WeakReference(hardened);
            hardened = null!;
            retained = null;

            // Even with a low process default, a collected ServicePoint would come back with limit 2.
            ServicePointManager.DefaultConnectionLimit = 2;
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();

            Assert.True(weak.IsAlive, "The hardened ServicePoint was collected.");
            ServicePoint after = ServicePointManager.FindServicePoint(uri);
            Assert.Same(weak.Target, after);
            Assert.Equal(20, after.ConnectionLimit);
        }
        finally
        {
            ServicePointManager.DefaultConnectionLimit = originalDefault;
        }
    }

    [Fact]
    public void EnsureHostDefaults_RetentionIsBounded()
    {
        for (int i = 0; i < Net462HttpHardening.MaxRetainedServicePoints + 20; i++)
        {
            Net462HttpHardening.EnsureHostDefaults(new Uri("http://hardening-bound-" + i + ".invalid/"), 4);
        }

        Assert.True(Net462HttpHardening.RetainedServicePointCount <= Net462HttpHardening.MaxRetainedServicePoints);
        Assert.NotNull(Net462HttpHardening.GetRetainedServicePoint(
            new Uri("http://hardening-bound-" + (Net462HttpHardening.MaxRetainedServicePoints + 19) + ".invalid/")));
    }

    [Fact]
    public void EnsureHostDefaults_ValidatesArguments()
    {
        Assert.Throws<ArgumentNullException>(() => Net462HttpHardening.EnsureHostDefaults(null!));
        Assert.Throws<ArgumentOutOfRangeException>(() => Net462HttpHardening.EnsureHostDefaults(new Uri("http://x.invalid/"), 0));
    }

    [Fact]
    public void ComputeWatchdogTimeout_IsTwoAndAHalfTimesHeartbeatWithFloor()
    {
        Assert.Equal(TimeSpan.FromSeconds(37.5), Net462HttpHardening.ComputeWatchdogTimeout(TimeSpan.FromSeconds(15)));
        Assert.Equal(Net462HttpHardening.MinimumWatchdogTimeout, Net462HttpHardening.ComputeWatchdogTimeout(TimeSpan.FromMilliseconds(1)));
        Assert.Equal(TimeSpan.MaxValue, Net462HttpHardening.ComputeWatchdogTimeout(TimeSpan.MaxValue));
    }
}
