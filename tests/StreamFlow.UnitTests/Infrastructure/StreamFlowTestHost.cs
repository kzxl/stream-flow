using System;
using System.Collections.Generic;
using System.Net.Http;
using System.Net.Http.Headers;
using System.Security.Claims;
using System.Threading.Tasks;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using StreamFlow.Server;

namespace StreamFlow.UnitTests.Infrastructure;

/// <summary>
/// In-memory ASP.NET Core host running <c>MapStreamFlow()</c> behind a header-driven test authentication middleware.
/// </summary>
/// <remarks>
/// <list type="bullet">
/// <item><c>Authorization: Bearer {user}</c> authenticates with a <see cref="ClaimTypes.NameIdentifier"/> claim.</item>
/// <item><c>X-Test-Claim: {claimType}={value}</c> authenticates with exactly that claim; claim type <c>name</c> maps to
/// <see cref="ClaimTypes.Name"/> (surfaced as <c>Identity.Name</c>); value <c>none</c> authenticates without any claim.</item>
/// </list>
/// </remarks>
internal sealed class StreamFlowTestHost : IAsyncDisposable
{
    public const string ClaimHeader = "X-Test-Claim";

    private readonly IHost _host;

    private StreamFlowTestHost(IHost host)
    {
        _host = host;
        Server = host.GetTestServer();
        Broker = host.Services.GetRequiredService<StreamBroker>();
        Metrics = host.Services.GetRequiredService<StreamFlowMetrics>();
    }

    public TestServer Server { get; }

    public StreamBroker Broker { get; }

    public StreamFlowMetrics Metrics { get; }

    public IServiceProvider Services => _host.Services;

    public static async Task<StreamFlowTestHost> StartAsync(Action<StreamFlowServerOptions>? configure = null)
    {
        IHost host = new HostBuilder()
            .ConfigureWebHost(web => web
                .UseTestServer()
                .ConfigureServices(services =>
                {
                    services.AddRouting();
                    services.AddStreamFlow(configure);
                })
                .Configure(app =>
                {
                    app.Use(async (context, next) =>
                    {
                        AuthenticateFromHeaders(context);
                        await next(context);
                    });
                    app.UseRouting();
                    app.UseEndpoints(endpoints => endpoints.MapStreamFlow());
                }))
            .Build();

        await host.StartAsync();
        return new StreamFlowTestHost(host);
    }

    public HttpClient CreateClient(string? bearerUser = null)
    {
        HttpClient client = Server.CreateClient();
        if (bearerUser is not null)
        {
            client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", bearerUser);
        }

        return client;
    }

    public async ValueTask DisposeAsync()
    {
        try
        {
            await _host.StopAsync(TimeSpan.FromSeconds(5));
        }
        finally
        {
            _host.Dispose();
        }
    }

    private static void AuthenticateFromHeaders(HttpContext context)
    {
        var claims = new List<Claim>();
        bool authenticated = false;

        string authorization = context.Request.Headers.Authorization.ToString();
        if (authorization.StartsWith("Bearer ", StringComparison.Ordinal))
        {
            claims.Add(new Claim(ClaimTypes.NameIdentifier, authorization.Substring("Bearer ".Length)));
            authenticated = true;
        }

        string custom = context.Request.Headers[ClaimHeader].ToString();
        if (custom.Length > 0)
        {
            authenticated = true;
            if (!string.Equals(custom, "none", StringComparison.Ordinal))
            {
                int eq = custom.IndexOf('=', StringComparison.Ordinal);
                string type = custom.Substring(0, eq);
                string value = custom.Substring(eq + 1);
                claims.Add(new Claim(type == "name" ? ClaimTypes.Name : type, value));
            }
        }

        if (authenticated)
        {
            context.User = new ClaimsPrincipal(new ClaimsIdentity(claims, "Test", ClaimTypes.Name, ClaimTypes.Role));
        }
    }
}
