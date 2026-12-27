using System.Globalization;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Metricoa;

/// <summary>
/// ASP.NET Core and Generic Host integration for <see cref="MetricoaClient"/>.
/// </summary>
public static class MetricoaServiceCollectionExtensions
{
    /// <summary>
    /// Registers <see cref="IMetricoaClient"/> and <see cref="MetricoaClient"/> as
    /// singletons. Configuration is read from <paramref name="sectionName"/>
    /// first, then from <c>METRICOA_*</c> configuration keys or environment
    /// variables. Missing keys or URL are a no-op; the client is disposed with
    /// the host, which flushes pending events on shutdown.
    /// </summary>
    public static IServiceCollection AddMetricoa(
        this IServiceCollection services,
        IConfiguration configuration,
        Action<MetricoaOptions>? configure = null,
        string sectionName = "Metricoa")
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configuration);
        ArgumentException.ThrowIfNullOrWhiteSpace(sectionName);

        var section = configuration.GetSection(sectionName);
        var options = BuildOptions(configuration, section, configure);

        services.AddSingleton(sp =>
        {
            var logger = sp.GetService<ILoggerFactory>()?.CreateLogger("Metricoa");
            if (options.OnError is null && logger is not null)
            {
                options.OnError = exception => logger.LogWarning(exception, "Metricoa delivery failed.");
            }

            return new MetricoaClient(options);
        });
        services.AddSingleton<IMetricoaClient>(sp => sp.GetRequiredService<MetricoaClient>());

        return services;
    }

    private static MetricoaOptions BuildOptions(
        IConfiguration configuration,
        IConfigurationSection section,
        Action<MetricoaOptions>? configure)
    {
        var options = new MetricoaOptions
        {
            Enabled = ReadBool(configuration, section, ["Enabled"], "METRICOA_ENABLED", true),
            IngestUrl = Read(configuration, section, ["Url", "IngestUrl"], "METRICOA_URL") ?? "https://metricoa.com",
            Key = Read(configuration, section, ["Key"], "METRICOA_KEY"),
            Service = Read(configuration, section, ["Service"], "METRICOA_SERVICE"),
            Environment = Read(configuration, section, ["Environment"], "METRICOA_ENVIRONMENT"),
            DefaultChannel = Read(configuration, section, ["DefaultChannel"], "METRICOA_DEFAULT_CHANNEL"),
        };

        var batchSize = ReadInt(configuration, section, ["BatchSize"], "METRICOA_BATCH_SIZE");
        if (batchSize is > 0) options.BatchSize = batchSize.Value;

        var timeoutSeconds = ReadInt(configuration, section, ["TimeoutSeconds"], "METRICOA_TIMEOUT_SECONDS");
        if (timeoutSeconds is > 0) options.Timeout = TimeSpan.FromSeconds(timeoutSeconds.Value);

        var maxBuffer = ReadInt(configuration, section, ["MaxBuffer"], "METRICOA_MAX_BUFFER");
        if (maxBuffer is > 0) options.MaxBuffer = maxBuffer.Value;

        var flushIntervalSeconds = ReadInt(configuration, section, ["FlushIntervalSeconds"], "METRICOA_FLUSH_INTERVAL_SECONDS");
        if (flushIntervalSeconds is > 0) options.FlushInterval = TimeSpan.FromSeconds(flushIntervalSeconds.Value);

        configure?.Invoke(options);

        return options;
    }

    private static string? Read(
        IConfiguration configuration,
        IConfigurationSection section,
        string[] sectionKeys,
        string envKey)
    {
        foreach (var key in sectionKeys)
        {
            var value = section[key];
            if (!string.IsNullOrWhiteSpace(value)) return value.Trim();
        }

        var fromConfiguration = configuration[envKey];
        if (!string.IsNullOrWhiteSpace(fromConfiguration)) return fromConfiguration.Trim();

        var fromEnvironment = System.Environment.GetEnvironmentVariable(envKey);
        return string.IsNullOrWhiteSpace(fromEnvironment) ? null : fromEnvironment.Trim();
    }

    private static bool ReadBool(
        IConfiguration configuration,
        IConfigurationSection section,
        string[] sectionKeys,
        string envKey,
        bool fallback)
    {
        var value = Read(configuration, section, sectionKeys, envKey);
        return bool.TryParse(value, out var parsed) ? parsed : fallback;
    }

    private static int? ReadInt(
        IConfiguration configuration,
        IConfigurationSection section,
        string[] sectionKeys,
        string envKey)
    {
        var value = Read(configuration, section, sectionKeys, envKey);
        return int.TryParse(value, NumberStyles.Integer, CultureInfo.InvariantCulture, out var parsed)
            ? parsed
            : null;
    }
}
