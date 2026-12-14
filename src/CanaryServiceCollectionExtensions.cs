using Azure.Identity;
using Confluent.Kafka;
using dotnet_kafka_canary.Kafka;
using dotnet_kafka_canary.Mqtt;
using dotnet_kafka_canary.Shared;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Options;
using MQTTnet;

namespace dotnet_kafka_canary;

public static class CanaryServiceCollectionExtensions
{
    /// <summary>
    /// Registers the canaries enabled with <c>KAFKA:Enabled</c> (default true) and <c>MQTT:Enabled</c>
    /// (default false), including their health checks. At least one canary must be enabled.
    /// </summary>
    public static IServiceCollection AddCanaries(this IServiceCollection services, IConfiguration configuration)
    {
        var kafkaEnabled = IsKafkaEnabled(configuration);
        var mqttEnabled = IsMqttEnabled(configuration);

        if (!kafkaEnabled && !mqttEnabled)
        {
            throw new InvalidOperationException(
                $"No canary is enabled. Set {KafkaOptions.SectionName}__ENABLED and/or {MqttOptions.SectionName}__ENABLED to true.");
        }

        services.AddHttpClient();
        var healthChecks = services.AddHealthChecks();

        // The CANARY_* credentials are shared by both canaries. Bind them into KafkaOptions for the existing
        // token-provider path, even when Kafka is disabled. Each canary requests its own resource scope.
        services
            .AddOptions<KafkaOptions>()
            .BindConfiguration(KafkaOptions.SectionName)
            .Configure(options =>
            {
                options.ClientId = configuration["CANARY_CLIENTID"];
                options.ClientSecret = configuration["CANARY_CLIENTSECRET"];
            });

        if (kafkaEnabled)
        {
            services.AddKafkaCanary();
            healthChecks.Add(CreateHealthCheck(CanaryKeys.Kafka));
        }

        if (mqttEnabled)
        {
            services.AddMqttCanary();
            healthChecks.Add(CreateHealthCheck(CanaryKeys.Mqtt));
        }

        return services;
    }

    public static bool IsKafkaEnabled(IConfiguration configuration) =>
        configuration.GetValue($"{KafkaOptions.SectionName}:{nameof(KafkaOptions.Enabled)}", true);

    public static bool IsMqttEnabled(IConfiguration configuration) =>
        configuration.GetValue($"{MqttOptions.SectionName}:{nameof(MqttOptions.Enabled)}", false);

    private static IServiceCollection AddKafkaCanary(this IServiceCollection services)
    {
        services
            .AddOptions<KafkaOptions>()
            .ValidateOnStart();
        services.AddSingleton<IValidateOptions<KafkaOptions>, KafkaOptionsValidator>();
        services.AddKeyedSingleton<CanaryState>(CanaryKeys.Kafka);
        services.AddKeyedSingleton<IOAuthTokenProvider>(CanaryKeys.Kafka, (provider, _) =>
        {
            var options = provider.GetRequiredService<IOptions<KafkaOptions>>().Value;
            return CreateTokenProvider(provider, options.OAuthScope!);
        });
        services.AddSingleton<KafkaClientConfigurationFactory>();
        services.AddSingleton<KafkaClientFactory>();
        services.AddSingleton(serviceProvider => serviceProvider.GetRequiredService<KafkaClientFactory>().Create());
        services.AddHostedService<KafkaCanaryService>();
        return services;
    }

    private static IServiceCollection AddMqttCanary(this IServiceCollection services)
    {
        services
            .AddOptions<MqttOptions>()
            .BindConfiguration(MqttOptions.SectionName)
            .ValidateOnStart();
        services.AddSingleton<IValidateOptions<MqttOptions>, MqttOptionsValidator>();
        services.AddKeyedSingleton<CanaryState>(CanaryKeys.Mqtt);
        services.AddKeyedSingleton<IOAuthTokenProvider>(CanaryKeys.Mqtt, (provider, _) =>
        {
            var mqttOptions = provider.GetRequiredService<IOptions<MqttOptions>>().Value;
            return CreateTokenProvider(provider, mqttOptions.OAuthScope!);
        });
        services.AddSingleton(serviceProvider =>
        {
            var options = serviceProvider.GetRequiredService<IOptions<MqttOptions>>().Value;
            var tokenProvider = options.AuthMode == MqttAuthMode.OAuthBearer
                ? serviceProvider.GetRequiredKeyedService<IOAuthTokenProvider>(CanaryKeys.Mqtt)
                : null;

            return new MqttClientOptionsFactory(
                options, tokenProvider, serviceProvider.GetRequiredService<ILogger<MqttClientOptionsFactory>>());
        });
        services.AddSingleton(_ => new MqttClientFactory().CreateMqttClient());
        services.AddHostedService<MqttCanaryService>();
        return services;
    }

    /// <summary>
    /// Creates a token provider with the shared identity in <c>KAFKA</c> and the canary-specific resource scope.
    /// </summary>
    private static IOAuthTokenProvider CreateTokenProvider(IServiceProvider serviceProvider, string scope)
    {
        var options = serviceProvider.GetRequiredService<IOptions<KafkaOptions>>().Value;
        if (options.UseWorkloadIdentity)
            return new WorkloadIdentityTokenProvider(new WorkloadIdentityCredential(), scope);

        return ActivatorUtilities.CreateInstance<ClientCredentialsTokenProvider>(
            serviceProvider,
            new OAuthClientCredentials(
                "Entra ID", options.ClientId!, options.ClientSecret!, options.TokenEndpoint!, scope));
    }

    private static HealthCheckRegistration CreateHealthCheck(string canary) =>
        new(
            $"{canary}_canary",
            serviceProvider => new CanaryHealthCheck(serviceProvider.GetRequiredKeyedService<CanaryState>(canary)),
            failureStatus: null,
            tags: [canary]);
}
