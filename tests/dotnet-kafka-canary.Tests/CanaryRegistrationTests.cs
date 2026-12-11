using dotnet_kafka_canary.Kafka;
using dotnet_kafka_canary.Mqtt;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using Xunit;

namespace dotnet_kafka_canary.Tests;

public sealed class CanaryRegistrationTests
{
    [Fact]
    public void RegistersOnlyKafkaByDefault()
    {
        var services = Register([]);

        Assert.Equal([typeof(KafkaCanaryService)], HostedServices(services));
        Assert.Equal(["kafka_canary"], HealthChecks(services));
    }

    [Fact]
    public void RegistersOnlyMqttWhenKafkaIsDisabled()
    {
        var services = Register(new()
        {
            ["KAFKA:ENABLED"] = "false",
            ["MQTT:ENABLED"] = "true"
        });

        Assert.Equal([typeof(MqttCanaryService)], HostedServices(services));
        Assert.Equal(["mqtt_canary"], HealthChecks(services));
    }

    [Fact]
    public void RegistersBothCanariesWhenEnabled()
    {
        var services = Register(new() { ["MQTT:ENABLED"] = "true" });

        Assert.Equal([typeof(KafkaCanaryService), typeof(MqttCanaryService)], HostedServices(services));
        Assert.Equal(["kafka_canary", "mqtt_canary"], HealthChecks(services));
    }

    [Fact]
    public void FailsWhenNoCanaryIsEnabled()
    {
        var exception = Assert.Throws<InvalidOperationException>(() => Register(new() { ["KAFKA:ENABLED"] = "false" }));

        Assert.Contains("No canary is enabled", exception.Message);
    }

    [Fact]
    public void ValidatesMqttOptionsWhenEnabled()
    {
        var services = Register(new()
        {
            ["KAFKA:ENABLED"] = "false",
            ["MQTT:ENABLED"] = "true",
            ["MQTT:AUTHMODE"] = "UsernamePassword"
        });
        using var provider = services.BuildServiceProvider();

        var exception = Assert.Throws<OptionsValidationException>(() => provider.GetRequiredService<IOptions<MqttOptions>>().Value);

        Assert.Contains("MQTT:Username is required.", exception.Failures);
    }

    private static ServiceCollection Register(Dictionary<string, string?> settings)
    {
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(settings).Build();
        var services = new ServiceCollection();
        services.AddSingleton<IConfiguration>(configuration);
        services.AddLogging();
        services.AddCanaries(configuration);
        return services;
    }

    private static Type?[] HostedServices(IServiceCollection services) =>
        services.Where(descriptor => descriptor.ServiceType == typeof(IHostedService))
            .Select(descriptor => descriptor.ImplementationType)
            .Where(type => type?.Namespace?.StartsWith("dotnet_kafka_canary", StringComparison.Ordinal) == true)
            .ToArray();

    private static string[] HealthChecks(IServiceCollection services)
    {
        using var provider = services.BuildServiceProvider();
        return provider.GetRequiredService<IOptions<HealthCheckServiceOptions>>().Value.Registrations
            .Select(registration => registration.Name)
            .ToArray();
    }
}
