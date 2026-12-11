using System.Security.Cryptography.X509Certificates;

namespace dotnet_kafka_canary.Mqtt;

public enum MqttAuthMode
{
    None,
    UsernamePassword,
    OAuthBearer,
    X509
}

public sealed class MqttOptions
{
    public const string SectionName = "MQTT";

    public bool Enabled { get; set; }
    public string Host { get; set; } = "localhost";
    public int Port { get; set; } = 8883;
    public bool UseTls { get; set; } = true;

    /// <summary>Optional PEM file with CA certificates to trust instead of the system trust store.</summary>
    public string? CaCertificatePath { get; set; }

    /// <summary>
    /// Revocation check for the broker certificate. <c>Online</c> needs egress to the CA's CRL/OCSP endpoints;
    /// use <c>NoCheck</c> when they are not reachable.
    /// </summary>
    public X509RevocationMode CertificateRevocationMode { get; set; } = X509RevocationMode.Online;

    /// <summary>Must be unique and stable per instance when using a persistent session.</summary>
    public string ClientId { get; set; } = $"mqtt-canary-{Guid.NewGuid():N}";

    /// <summary>Base topic; each instance publishes and subscribes on <c>{Topic}/{ClientId}</c>.</summary>
    public string Topic { get; set; } = "v1/canary/dotnet-mqtt-canary";

    public int Qos { get; set; } = 1;
    public bool CleanStart { get; set; }
    public int SessionExpirySeconds { get; set; } = 300;
    public int KeepAliveSeconds { get; set; } = 30;

    /// <summary>
    /// <see cref="MqttAuthMode.OAuthBearer"/> uses the identity credentials and token endpoint from the
    /// <c>KAFKA</c> section, with a separate HiveMQ resource scope.
    /// </summary>
    public MqttAuthMode AuthMode { get; set; } = MqttAuthMode.OAuthBearer;
    public string? Username { get; set; }
    public string? Password { get; set; }
    public string? OAuthScope { get; set; }

    /// <summary>PEM client certificate and private key for <see cref="MqttAuthMode.X509"/>.</summary>
    public string? ClientCertificatePath { get; set; }
    public string? ClientKeyPath { get; set; }

    public int ConnectTimeoutMs { get; set; } = 10_000;
    public int ReconnectBackoffMs { get; set; } = 1_000;
    public int ReconnectBackoffMaxMs { get; set; } = 30_000;

    /// <summary>Reconnect with a fresh access token this long before the current one expires.</summary>
    public int TokenRefreshBeforeExpiryMs { get; set; } = 300_000;

    public int PublishTimeoutMs { get; set; } = 30_000;
    public int ConsumeTimeoutMs { get; set; } = 120_000;
    public int ProduceIntervalMs { get; set; } = 1_000;

    public string InstanceTopic => $"{Topic.TrimEnd('/')}/{ClientId}";
}
