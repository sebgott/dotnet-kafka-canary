using System.Security.Cryptography.X509Certificates;
using System.Text;
using dotnet_kafka_canary.Kafka;
using dotnet_kafka_canary.Mqtt;
using dotnet_kafka_canary.Shared;
using Microsoft.Extensions.Options;
using Xunit;

namespace dotnet_kafka_canary.Tests;

public sealed class MqttOptionsTests
{
    private readonly KafkaOptions _kafkaOptions = new()
    {
        ClientId = "client-id",
        ClientSecret = "client-secret",
        TokenEndpoint = "https://login.microsoftonline.com/tenant/oauth2/v2.0/token",
        OAuthScope = "api://kafka/.default"
    };

    private readonly MqttOptionsValidator _validator;

    public MqttOptionsTests()
    {
        _validator = new MqttOptionsValidator(Options.Create(_kafkaOptions));
    }

    [Fact]
    public void AcceptsOAuthWithKafkaIdentity()
    {
        Assert.True(_validator.Validate(null, CreateValidOAuthOptions()).Succeeded);
    }

    [Fact]
    public void RequiresHiveMqScopeSeparatelyFromKafkaScope()
    {
        _kafkaOptions.OAuthScope = null;
        var options = CreateValidOAuthOptions();

        Assert.True(_validator.Validate(null, options).Succeeded);
    }

    [Fact]
    public void IgnoresKafkaIdentityForOtherAuthModes()
    {
        _kafkaOptions.ClientSecret = null;
        var options = CreateValidOAuthOptions();
        options.AuthMode = MqttAuthMode.None;

        Assert.True(_validator.Validate(null, options).Succeeded);
    }

    [Theory]
    [InlineData("wildcard_topic")]
    [InlineData("client_id_slash")]
    [InlineData("qos")]
    [InlineData("workload_identity_scope")]
    [InlineData("missing_mqtt_scope")]
    [InlineData("missing_client_secret")]
    [InlineData("username_password")]
    [InlineData("x509_without_tls")]
    [InlineData("ca_without_tls")]
    public void RejectsInvalidConfiguration(string scenario)
    {
        var options = CreateValidOAuthOptions();
        var expected = scenario switch
        {
            "wildcard_topic" => Set(() => options.Topic = "v1/canary/#", "Topic must not contain wildcards"),
            "client_id_slash" => Set(() => options.ClientId = "pod/1", "ClientId must not contain"),
            "qos" => Set(() => options.Qos = 3, "Qos must be 0, 1 or 2"),
            "workload_identity_scope" => Set(() =>
            {
                _kafkaOptions.UseWorkloadIdentity = true;
                options.OAuthScope = "api://hivemq";
            }, "MQTT:OAuthScope must end with /.default"),
            "missing_mqtt_scope" => Set(() => options.OAuthScope = null, "MQTT:OAuthScope is required"),
            "missing_client_secret" => Set(() => _kafkaOptions.ClientSecret = null, "CANARY_CLIENTSECRET is required"),
            "username_password" => Set(() => options.AuthMode = MqttAuthMode.UsernamePassword, "Username is required"),
            "x509_without_tls" => Set(() =>
            {
                options.AuthMode = MqttAuthMode.X509;
                options.UseTls = false;
            }, "UseTls must be true for X509"),
            "ca_without_tls" => Set(() =>
            {
                options.CaCertificatePath = "/etc/ca.crt";
                options.UseTls = false;
            }, "CaCertificatePath requires UseTls"),
            _ => throw new ArgumentOutOfRangeException(nameof(scenario))
        };

        var result = _validator.Validate(null, options);

        Assert.True(result.Failed);
        Assert.Contains(result.Failures!, failure => failure.Contains(expected, StringComparison.Ordinal));
    }

    [Fact]
    public async Task SendsAccessTokenAsPasswordAndReportsExpiry()
    {
        var expiresOn = DateTimeOffset.UtcNow.AddHours(1);
        var options = CreateValidOAuthOptions();
        var factory = new MqttClientOptionsFactory(options, new StubTokenProvider(new OAuthToken("jwt", expiresOn)));

        var result = await factory.CreateAsync(CancellationToken.None);

        Assert.Equal(expiresOn, result.CredentialsExpireOn);
        Assert.Equal(options.ClientId, result.ClientOptions.ClientId);
        Assert.False(result.ClientOptions.CleanSession);
        Assert.Equal((uint)options.SessionExpirySeconds, result.ClientOptions.SessionExpiryInterval);
        Assert.True(result.ClientOptions.ChannelOptions.TlsOptions.UseTls);
        Assert.Equal(options.ClientId, result.ClientOptions.Credentials.GetUserName(result.ClientOptions));
        Assert.Equal("jwt", Encoding.UTF8.GetString(result.ClientOptions.Credentials.GetPassword(result.ClientOptions)));
    }

    [Fact]
    public async Task AppliesConfiguredCertificateRevocationMode()
    {
        var options = CreateValidOAuthOptions();
        options.AuthMode = MqttAuthMode.UsernamePassword;
        options.Username = "dotnet-mqtt-canary";
        options.Password = "secret";
        options.CertificateRevocationMode = X509RevocationMode.NoCheck;
        var factory = new MqttClientOptionsFactory(options, tokenProvider: null);

        var result = await factory.CreateAsync(CancellationToken.None);

        Assert.Equal(X509RevocationMode.NoCheck, result.ClientOptions.ChannelOptions.TlsOptions.RevocationMode);
    }

    [Fact]
    public void InstanceTopicIsScopedToClientId()
    {
        var options = new MqttOptions { Topic = "v1/canary/dotnet-mqtt-canary", ClientId = "pod-1" };

        Assert.Equal("v1/canary/dotnet-mqtt-canary/pod-1", options.InstanceTopic);
    }

    private static string Set(Action change, string expected)
    {
        change();
        return expected;
    }

    private static MqttOptions CreateValidOAuthOptions() => new()
    {
        Enabled = true,
        Host = "mqtt.example.com",
        ClientId = "canary-pod-1",
        AuthMode = MqttAuthMode.OAuthBearer,
        OAuthScope = "api://hivemq/.default"
    };

    private sealed class StubTokenProvider(OAuthToken token) : IOAuthTokenProvider
    {
        public Task<OAuthToken> FetchTokenAsync(CancellationToken cancellationToken = default) => Task.FromResult(token);
    }
}
