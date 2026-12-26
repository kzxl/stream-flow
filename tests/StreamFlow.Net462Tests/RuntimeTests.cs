using System;
using System.Reflection;
using System.Runtime.Versioning;
using Xunit;

namespace StreamFlow.Net462Tests;

public sealed class RuntimeTests
{
    [Fact]
    public void CompiledForNet462()
    {
#if NET462
        const bool isNet462 = true;
#else
        const bool isNet462 = false;
#endif
        Assert.True(isNet462, "This assembly must be compiled for net462.");

        var attribute = typeof(RuntimeTests).Assembly.GetCustomAttribute<TargetFrameworkAttribute>();
        Assert.NotNull(attribute);
        Assert.Equal(".NETFramework,Version=v4.6.2", attribute!.FrameworkName);
    }

    [Fact]
    public void ExecutesOnDotNetFrameworkClr()
    {
        // .NET Framework hosts the BCL in mscorlib on CLR 4.x; .NET Core/5+ uses System.Private.CoreLib.
        Assert.Equal("mscorlib", typeof(object).Assembly.GetName().Name);
        Assert.Equal(4, Environment.Version.Major);

        string? setupFramework = AppDomain.CurrentDomain.SetupInformation.TargetFrameworkName;
        if (setupFramework != null)
        {
            Assert.StartsWith(".NETFramework", setupFramework, StringComparison.Ordinal);
        }
    }

    [Fact]
    public void ClientAssemblyIsTheNet462Build()
    {
        var attribute = typeof(StreamFlow.Client.SseStreamClient).Assembly.GetCustomAttribute<TargetFrameworkAttribute>();
        Assert.NotNull(attribute);
        Assert.Equal(".NETFramework,Version=v4.6.2", attribute!.FrameworkName);
    }
}
