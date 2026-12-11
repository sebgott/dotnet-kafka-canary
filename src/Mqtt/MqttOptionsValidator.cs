using Microsoft.Extensions.Options;

namespace dotnet_kafka_canary.Mqtt;

public sealed class MqttOptionsValidator : IValidateOptions<MqttOptions>
{
    public ValidateOptionsResult Validate(string? name, MqttOptions options)
    {
        var failures = new List<string>();

        Require(options.Host, nameof(options.Host), failures);
        Require(options.ClientId, nameof(options.ClientId), failures);
        Require(options.Topic, nameof(options.Topic), failures);
        RequirePositive(options.ConnectTimeoutMs, nameof(options.ConnectTimeoutMs), failures);
        RequirePositive(options.ReconnectBackoffMs, nameof(options.ReconnectBackoffMs), failures);
        RequirePositive(options.ReconnectBackoffMaxMs, nameof(options.ReconnectBackoffMaxMs), failures);
        RequirePositive(options.PublishTimeoutMs, nameof(options.PublishTimeoutMs), failures);
        RequirePositive(options.ConsumeTimeoutMs, nameof(options.ConsumeTimeoutMs), failures);
        RequirePositive(options.ProduceIntervalMs, nameof(options.ProduceIntervalMs), failures);
        RequirePositive(options.KeepAliveSeconds, nameof(options.KeepAliveSeconds), failures);

        if (options.Port is <= 0 or > 65_535)
            failures.Add($"{MqttOptions.SectionName}:{nameof(options.Port)} must be between 1 and 65535.");

        if (options.Qos is < 0 or > 2)
            failures.Add($"{MqttOptions.SectionName}:{nameof(options.Qos)} must be 0, 1 or 2.");

        if (options.SessionExpirySeconds < 0)
            failures.Add($"{MqttOptions.SectionName}:{nameof(options.SessionExpirySeconds)} must not be negative.");

        if (options.TokenRefreshBeforeExpiryMs < 0)
            failures.Add($"{MqttOptions.SectionName}:{nameof(options.TokenRefreshBeforeExpiryMs)} must not be negative.");

        if (options.ReconnectBackoffMaxMs < options.ReconnectBackoffMs)
        {
            failures.Add(
                $"{MqttOptions.SectionName}:{nameof(options.ReconnectBackoffMaxMs)} must be greater than or equal to {nameof(options.ReconnectBackoffMs)}.");
        }

        if (!string.IsNullOrEmpty(options.Topic) && options.Topic.IndexOfAny(['+', '#']) >= 0)
            failures.Add($"{MqttOptions.SectionName}:{nameof(options.Topic)} must not contain wildcards.");

        if (!string.IsNullOrEmpty(options.ClientId) && options.ClientId.IndexOfAny(['+', '#', '/']) >= 0)
            failures.Add($"{MqttOptions.SectionName}:{nameof(options.ClientId)} must not contain '+', '#' or '/'.");

        if (!string.IsNullOrWhiteSpace(options.CaCertificatePath) && !options.UseTls)
            failures.Add($"{MqttOptions.SectionName}:{nameof(options.CaCertificatePath)} requires {nameof(options.UseTls)}.");

        switch (options.AuthMode)
        {
            case MqttAuthMode.None:
                break;

            case MqttAuthMode.UsernamePassword:
                Require(options.Username, nameof(options.Username), failures);
                Require(options.Password, nameof(options.Password), failures);
                break;

            case MqttAuthMode.OAuthBearer:
                Require(options.OAuthScope, nameof(options.OAuthScope), failures);

                if (options.UseWorkloadIdentity)
                {
                    if (!string.IsNullOrWhiteSpace(options.OAuthScope)
                        && !options.OAuthScope.EndsWith("/.default", StringComparison.Ordinal))
                    {
                        failures.Add($"{MqttOptions.SectionName}:{nameof(options.OAuthScope)} must end with /.default for Azure Workload Identity.");
                    }

                    break;
                }

                Require(options.OAuthClientId, nameof(options.OAuthClientId), failures);
                Require(options.OAuthClientSecret, nameof(options.OAuthClientSecret), failures);

                if (string.IsNullOrWhiteSpace(options.TokenEndpoint))
                {
                    failures.Add($"{MqttOptions.SectionName}:{nameof(options.TokenEndpoint)} is required for OAuthBearer.");
                }
                else if (!Uri.TryCreate(options.TokenEndpoint, UriKind.Absolute, out _))
                {
                    failures.Add($"{MqttOptions.SectionName}:{nameof(options.TokenEndpoint)} must be an absolute URI.");
                }

                break;

            case MqttAuthMode.X509:
                if (!options.UseTls)
                    failures.Add($"{MqttOptions.SectionName}:{nameof(options.UseTls)} must be true for X509.");
                Require(options.ClientCertificatePath, nameof(options.ClientCertificatePath), failures);
                Require(options.ClientKeyPath, nameof(options.ClientKeyPath), failures);
                break;

            default:
                failures.Add(
                    $"{MqttOptions.SectionName}:{nameof(options.AuthMode)} must be None, UsernamePassword, OAuthBearer or X509.");
                break;
        }

        return failures.Count == 0
            ? ValidateOptionsResult.Success
            : ValidateOptionsResult.Fail(failures);
    }

    private static void Require(string? value, string propertyName, ICollection<string> failures)
    {
        if (string.IsNullOrWhiteSpace(value))
            failures.Add($"{MqttOptions.SectionName}:{propertyName} is required.");
    }

    private static void RequirePositive(int value, string propertyName, ICollection<string> failures)
    {
        if (value <= 0)
            failures.Add($"{MqttOptions.SectionName}:{propertyName} must be greater than zero.");
    }
}
