using System.Net;
using System.Text.Json;
using Metricoa;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace Metricoa.Tests;

public sealed class MetricoaHostingTests
{
    private sealed class RecordingHandler : HttpMessageHandler
    {
        public List<string> Bodies { get; } = [];

        protected override async Task<HttpResponseMessage> SendAsync(
            HttpRequestMessage request,
            CancellationToken cancellationToken)
        {
            var body = request.Content is null
                ? string.Empty
                : await request.Content.ReadAsStringAsync(cancellationToken);
            Bodies.Add(body);

            return new HttpResponseMessage(HttpStatusCode.Accepted);
        }
    }

    private static IConfiguration Configuration(Dictionary<string, string?> values) =>
        new ConfigurationBuilder().AddInMemoryCollection(values).Build();

    [Fact]
    public async Task AddMetricoaReadsSectionAndAppliesDefaults()
    {
        var handler = new RecordingHandler();
        var configuration = Configuration(new Dictionary<string, string?>
        {
            ["Metricoa:Url"] = "https://metricoa.test",
            ["Metricoa:Key"] = "pk_test",
            ["Metricoa:Service"] = "cronago",
            ["Metricoa:Environment"] = "production",
            ["Metricoa:BatchSize"] = "2",
            ["Metricoa:TimeoutSeconds"] = "3",
            ["Metricoa:MaxBuffer"] = "50",
            ["Metricoa:FlushIntervalSeconds"] = "9",
        });

        var services = new ServiceCollection();
        services.AddMetricoa(configuration, options =>
        {
            options.HttpClient = new HttpClient(handler);
        });

        await using var provider = services.BuildServiceProvider();
        var client = provider.GetRequiredService<IMetricoaClient>();
        Assert.Same(client, provider.GetRequiredService<MetricoaClient>());
        Assert.True(client.Enabled);

        client.Track("user_registered", userId: "u_1", channel: "auth");
        await client.FlushAsync();

        using var document = JsonDocument.Parse(Assert.Single(handler.Bodies));
        var payload = document.RootElement.GetProperty("events")[0];
        Assert.Equal("cronago", payload.GetProperty("tags").GetProperty("service").GetString());
        Assert.Equal("production", payload.GetProperty("tags").GetProperty("environment").GetString());
    }

    [Fact]
    public async Task AddMetricoaIsDisabledWithoutAKeyOrWhenDisabled()
    {
        var withoutKey = new ServiceCollection();
        withoutKey.AddMetricoa(Configuration(new Dictionary<string, string?>
        {
            ["Metricoa:Url"] = "https://metricoa.test",
        }));
        await using (var provider = withoutKey.BuildServiceProvider())
        {
            Assert.False(provider.GetRequiredService<IMetricoaClient>().Enabled);
        }

        var disabled = new ServiceCollection();
        disabled.AddMetricoa(Configuration(new Dictionary<string, string?>
        {
            ["Metricoa:Enabled"] = "false",
            ["Metricoa:Key"] = "pk_test",
        }));
        await using (var provider = disabled.BuildServiceProvider())
        {
            Assert.False(provider.GetRequiredService<IMetricoaClient>().Enabled);
        }
    }
}
