using dotnet_kafka_canary.Kafka;
using dotnet_kafka_canary.Mqtt;
using dotnet_kafka_canary.Shared;
using System.Collections.Concurrent;
using System.Net;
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

    [Fact]
    public void ValidatesKafkaIdentityForMqttOAuthWhenKafkaIsDisabled()
    {
        var services = Register(new()
        {
            ["KAFKA:ENABLED"] = "false",
            ["CANARY_CLIENTID"] = "client-id",
            ["MQTT:ENABLED"] = "true"
        });
        using var provider = services.BuildServiceProvider();

        var exception = Assert.Throws<OptionsValidationException>(() => provider.GetRequiredService<IOptions<MqttOptions>>().Value);

        Assert.Contains("CANARY_CLIENTSECRET is required.", exception.Failures);
        Assert.DoesNotContain(exception.Failures, failure => failure.Contains("KAFKA:Topic", StringComparison.Ordinal));
    }

    [Fact]
    public void MqttUsesKafkaIdentityWhenKafkaIsDisabled()
    {
        var services = Register(new()
        {
            ["KAFKA:ENABLED"] = "false",
            ["CANARY_CLIENTID"] = "client-id",
            ["CANARY_CLIENTSECRET"] = "client-secret",
            ["KAFKA:TOKENENDPOINT"] = "https://login.microsoftonline.com/tenant/oauth2/v2.0/token",
            ["MQTT:OAUTHSCOPE"] = "api://hivemq/.default",
            ["MQTT:ENABLED"] = "true"
        });
        using var provider = services.BuildServiceProvider();

        Assert.NotNull(provider.GetRequiredService<IOptions<MqttOptions>>().Value);
        Assert.IsType<ClientCredentialsTokenProvider>(
            provider.GetRequiredKeyedService<IOAuthTokenProvider>(CanaryKeys.Mqtt));
        Assert.NotNull(provider.GetRequiredService<MqttClientOptionsFactory>());
    }

    [Fact]
    public async Task KafkaAndMqttRequestTokensForTheirOwnScopesUsingTheSameClientIdentity()
    {
        var requestBodies = new ConcurrentBag<string>();
        var services = Register(new()
        {
            ["CANARY_CLIENTID"] = "client-id",
            ["CANARY_CLIENTSECRET"] = "client-secret",
            ["KAFKA:TOKENENDPOINT"] = "https://login.microsoftonline.com/tenant/oauth2/v2.0/token",
            ["KAFKA:OAUTHSCOPE"] = "api://kafka/.default",
            ["MQTT:OAUTHSCOPE"] = "api://hivemq/.default",
            ["MQTT:ENABLED"] = "true"
        });
        services.AddSingleton<IHttpClientFactory>(new RecordingHttpClientFactory(requestBodies));
        using var provider = services.BuildServiceProvider();

        var kafkaTokenProvider = provider.GetRequiredKeyedService<IOAuthTokenProvider>(CanaryKeys.Kafka);
        var mqttTokenProvider = provider.GetRequiredKeyedService<IOAuthTokenProvider>(CanaryKeys.Mqtt);

        Assert.IsType<ClientCredentialsTokenProvider>(kafkaTokenProvider);
        Assert.IsType<ClientCredentialsTokenProvider>(mqttTokenProvider);
        Assert.NotSame(kafkaTokenProvider, mqttTokenProvider);

        await kafkaTokenProvider.FetchTokenAsync();
        await mqttTokenProvider.FetchTokenAsync();

        Assert.Equal(2, requestBodies.Count);
        Assert.Contains(requestBodies, body =>
            body.Contains("client_id=client-id", StringComparison.Ordinal)
            && body.Contains("scope=api%3A%2F%2Fkafka%2F.default", StringComparison.Ordinal));
        Assert.Contains(requestBodies, body =>
            body.Contains("client_id=client-id", StringComparison.Ordinal)
            && body.Contains("scope=api%3A%2F%2Fhivemq%2F.default", StringComparison.Ordinal));
    }

    private sealed class RecordingHttpClientFactory(ConcurrentBag<string> requestBodies) : IHttpClientFactory, IDisposable
    {
        private readonly HttpClient _client = new(new RecordingHandler(requestBodies));

        public HttpClient CreateClient(string name) => _client;

        public void Dispose() => _client.Dispose();
    }

    private sealed class RecordingHandler(ConcurrentBag<string> requestBodies) : HttpMessageHandler
    {
        protected override async Task<HttpResponseMessage> SendAsync(
            HttpRequestMessage request,
            CancellationToken cancellationToken)
        {
            requestBodies.Add(await request.Content!.ReadAsStringAsync(cancellationToken));
            return new HttpResponseMessage(HttpStatusCode.OK)
            {
                Content = new StringContent("{\"access_token\":\"test-token\",\"expires_in\":3600}")
            };
        }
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
