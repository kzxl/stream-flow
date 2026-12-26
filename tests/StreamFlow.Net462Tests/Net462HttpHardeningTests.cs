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
