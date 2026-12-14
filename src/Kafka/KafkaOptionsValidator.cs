using Confluent.Kafka;
using Microsoft.Extensions.Options;

namespace dotnet_kafka_canary.Kafka;

public sealed class KafkaOptionsValidator : IValidateOptions<KafkaOptions>
{
    public ValidateOptionsResult Validate(string? name, KafkaOptions options)
    {
        var failures = new List<string>();

        Require(options.Topic, nameof(options.Topic), failures);
        Require(options.BootstrapServers, nameof(options.BootstrapServers), failures);
        Require(options.GroupId, nameof(options.GroupId), failures);
        RequirePositive(options.ProducerMessageTimeoutMs, nameof(options.ProducerMessageTimeoutMs), failures);
        RequirePositive(options.RetryBackoffMs, nameof(options.RetryBackoffMs), failures);
        RequirePositive(options.RetryBackoffMaxMs, nameof(options.RetryBackoffMaxMs), failures);
        RequirePositive(options.ConsumeTimeoutMs, nameof(options.ConsumeTimeoutMs), failures);
        RequirePositive(options.ProduceIntervalMs, nameof(options.ProduceIntervalMs), failures);

        if (options.RetryBackoffMaxMs < options.RetryBackoffMs)
        {
            failures.Add(
                $"{KafkaOptions.SectionName}:{nameof(options.RetryBackoffMaxMs)} must be greater than or equal to {nameof(options.RetryBackoffMs)}.");
        }

        switch (options.SaslMechanism)
        {
            case SaslMechanism.OAuthBearer:
                ValidateOAuthIdentity(options, options.OAuthScope, KafkaOptions.SectionName, failures);
                break;

            case SaslMechanism.ScramSha512:
                Require(options.SaslUsername, nameof(options.SaslUsername), failures);
                Require(options.SaslPassword, nameof(options.SaslPassword), failures);
                break;

            default:
                failures.Add(
                    $"{KafkaOptions.SectionName}:{nameof(options.SaslMechanism)} must be OAuthBearer or ScramSha512.");
                break;
        }

        return failures.Count == 0
            ? ValidateOptionsResult.Success
            : ValidateOptionsResult.Fail(failures);
    }

    /// <summary>
    /// Validates the Entra ID identity (client credentials or Workload Identity) configured in the
    /// <c>KAFKA</c> section, which is shared by the Kafka and MQTT canaries.
    /// </summary>
    internal static void ValidateOAuthIdentity(
        KafkaOptions options,
        string? oauthScope,
        string scopeSectionName,
        ICollection<string> failures)
    {
        Require(oauthScope, nameof(options.OAuthScope), scopeSectionName, failures);

        if (options.UseWorkloadIdentity)
        {
            if (!string.IsNullOrWhiteSpace(oauthScope)
                && !oauthScope.EndsWith("/.default", StringComparison.Ordinal))
            {
                failures.Add($"{scopeSectionName}:{nameof(options.OAuthScope)} must end with /.default for Azure Workload Identity.");
            }

            return;
        }

        RequireEnvironmentVariable(options.ClientId, "CANARY_CLIENTID", failures);
        RequireEnvironmentVariable(options.ClientSecret, "CANARY_CLIENTSECRET", failures);

        if (string.IsNullOrWhiteSpace(options.TokenEndpoint))
        {
            failures.Add($"{KafkaOptions.SectionName}:{nameof(options.TokenEndpoint)} is required for OAuthBearer.");
        }
        else if (!Uri.TryCreate(options.TokenEndpoint, UriKind.Absolute, out _))
        {
            failures.Add($"{KafkaOptions.SectionName}:{nameof(options.TokenEndpoint)} must be an absolute URI.");
        }
    }

    private static void Require(string? value, string propertyName, ICollection<string> failures)
        => Require(value, propertyName, KafkaOptions.SectionName, failures);

    private static void RequireEnvironmentVariable(
        string? value,
        string variableName,
        ICollection<string> failures)
    {
        if (string.IsNullOrWhiteSpace(value))
            failures.Add($"{variableName} is required.");
    }

    private static void Require(
        string? value,
        string propertyName,
        string sectionName,
        ICollection<string> failures)
    {
        if (string.IsNullOrWhiteSpace(value))
            failures.Add($"{sectionName}:{propertyName} is required.");
    }

    private static void RequirePositive(int value, string propertyName, ICollection<string> failures)
    {
        if (value <= 0)
            failures.Add($"{KafkaOptions.SectionName}:{propertyName} must be greater than zero.");
    }
}
