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
            .BindConfiguration(KafkaOptions.SectionName)
            .ValidateOnStart();
        services.AddSingleton<IValidateOptions<KafkaOptions>, KafkaOptionsValidator>();
        services.AddKeyedSingleton<CanaryState>(CanaryKeys.Kafka);
        services.AddKeyedSingleton<IOAuthTokenProvider>(CanaryKeys.Kafka, (serviceProvider, _) =>
        {
            var options = serviceProvider.GetRequiredService<IOptions<KafkaOptions>>().Value;
            if (options is { SaslMechanism: SaslMechanism.OAuthBearer, UseWorkloadIdentity: true })
                return new WorkloadIdentityTokenProvider(new WorkloadIdentityCredential(), options.OAuthScope!);

            return ActivatorUtilities.CreateInstance<ClientCredentialsTokenProvider>(
                serviceProvider,
                new OAuthClientCredentials(
                    "Kafka", options.ClientId!, options.ClientSecret!, options.TokenEndpoint!, options.OAuthScope!));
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
        services.AddSingleton(serviceProvider =>
        {
            var options = serviceProvider.GetRequiredService<IOptions<MqttOptions>>().Value;
            IOAuthTokenProvider? tokenProvider = null;
            if (options.AuthMode == MqttAuthMode.OAuthBearer)
            {
                tokenProvider = options.UseWorkloadIdentity
                    ? new WorkloadIdentityTokenProvider(new WorkloadIdentityCredential(), options.OAuthScope!)
                    : ActivatorUtilities.CreateInstance<ClientCredentialsTokenProvider>(
                        serviceProvider,
                        new OAuthClientCredentials(
                            "MQTT", options.OAuthClientId!, options.OAuthClientSecret!, options.TokenEndpoint!,
                            options.OAuthScope!));
            }

            return new MqttClientOptionsFactory(options, tokenProvider);
        });
        services.AddSingleton(_ => new MqttClientFactory().CreateMqttClient());
        services.AddHostedService<MqttCanaryService>();
        return services;
    }

    private static HealthCheckRegistration CreateHealthCheck(string canary) =>
        new(
            $"{canary}_canary",
            serviceProvider => new CanaryHealthCheck(serviceProvider.GetRequiredKeyedService<CanaryState>(canary)),
            failureStatus: null,
            tags: [canary]);
}
