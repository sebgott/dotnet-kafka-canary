using System.Net.Security;
using System.Security.Cryptography.X509Certificates;
using dotnet_kafka_canary.Shared;
using Microsoft.Extensions.Logging;
using MQTTnet;
using MQTTnet.Formatter;

namespace dotnet_kafka_canary.Mqtt;

/// <param name="CredentialsExpireOn">When the access token used as password expires, for OAuthBearer.</param>
public sealed record MqttConnectOptions(MqttClientOptions ClientOptions, DateTimeOffset? CredentialsExpireOn);

/// <summary>
/// Builds MQTT 5 client options per connection attempt, so that rotated certificates and fresh access tokens
/// are picked up on reconnect.
/// </summary>
public sealed class MqttClientOptionsFactory(
    MqttOptions options,
    IOAuthTokenProvider? tokenProvider,
    ILogger<MqttClientOptionsFactory>? logger = null)
{
    public async Task<MqttConnectOptions> CreateAsync(CancellationToken cancellationToken)
    {
        var builder = new MqttClientOptionsBuilder()
            .WithTcpServer(options.Host, options.Port)
            .WithProtocolVersion(MqttProtocolVersion.V500)
            .WithClientId(options.ClientId)
            .WithCleanStart(options.CleanStart)
            .WithSessionExpiryInterval((uint)options.SessionExpirySeconds)
            .WithKeepAlivePeriod(TimeSpan.FromSeconds(options.KeepAliveSeconds))
            .WithTimeout(TimeSpan.FromMilliseconds(options.ConnectTimeoutMs));

        if (options.UseTls)
            builder.WithTlsOptions(CreateTlsOptions());

        DateTimeOffset? credentialsExpireOn = null;
        switch (options.AuthMode)
        {
            case MqttAuthMode.UsernamePassword:
                builder.WithCredentials(options.Username, options.Password);
                break;

            case MqttAuthMode.OAuthBearer:
                if (tokenProvider is null)
                    throw new InvalidOperationException("No OAuth token provider is configured for MQTT.");

                // HiveMQ ESE reads the JWT from the CONNECT password; the username is not used for authentication.
                var token = await tokenProvider.FetchTokenAsync(cancellationToken);
                builder.WithCredentials(
                    string.IsNullOrWhiteSpace(options.Username) ? options.ClientId : options.Username,
                    token.AccessToken);
                credentialsExpireOn = token.ExpiresOn;
                break;
        }

        return new MqttConnectOptions(builder.Build(), credentialsExpireOn);
    }

    private MqttClientTlsOptions CreateTlsOptions()
    {
        var tls = new MqttClientTlsOptionsBuilder()
            .UseTls()
            .WithRevocationMode(options.CertificateRevocationMode);

        if (options.AuthMode == MqttAuthMode.X509)
            tls.WithClientCertificates(new X509Certificate2Collection(LoadClientCertificate()));

        var trustedCertificates = new X509Certificate2Collection();
        var useCustomTrust = false;
        if (!string.IsNullOrWhiteSpace(options.CaCertificatePath))
        {
            trustedCertificates.ImportFromPemFile(options.CaCertificatePath);
            useCustomTrust = true;
        }

        tls.WithCertificateValidationHandler(args =>
        {
            var accepted = useCustomTrust
                ? ValidateServerCertificate(args.Certificate, args.Chain, args.SslPolicyErrors, trustedCertificates)
                : args.SslPolicyErrors == SslPolicyErrors.None;

            if (!accepted)
            {
                var chainStatus = FormatChainStatus(args.Chain);
                logger?.LogError(
                    "MQTT TLS certificate rejected for {Host}:{Port}: policy_errors={PolicyErrors} chain_status={ChainStatus} subject={Subject} issuer={Issuer} custom_ca={CustomCa}",
                    options.Host,
                    options.Port,
                    args.SslPolicyErrors,
                    chainStatus,
                    args.Certificate?.Subject,
                    args.Certificate?.Issuer,
                    useCustomTrust);
            }

            return accepted;
        });

        return tls.Build();
    }

    private static string FormatChainStatus(X509Chain? chain)
    {
        if (chain is null)
            return "unavailable";

        if (chain.ChainStatus.Length == 0)
            return "none";

        return string.Join(
            "; ",
            chain.ChainStatus.Select(status => $"{status.Status}: {status.StatusInformation.Trim()}"));
    }

    private X509Certificate2 LoadClientCertificate()
    {
        using var pem = X509Certificate2.CreateFromPemFile(options.ClientCertificatePath!, options.ClientKeyPath);
        // Re-import so the private key is usable by SslStream on all platforms.
        return X509CertificateLoader.LoadPkcs12(pem.Export(X509ContentType.Pkcs12), null);
    }

    internal static bool ValidateServerCertificate(
        X509Certificate? certificate,
        X509Chain? presentedChain,
        SslPolicyErrors errors,
        X509Certificate2Collection trustedCertificates)
    {
        if (errors == SslPolicyErrors.None)
            return true;

        // Only chain errors can be resolved by the custom trust store; a host name mismatch is always fatal.
        if (certificate is null || errors != SslPolicyErrors.RemoteCertificateChainErrors)
            return false;

        using var chain = new X509Chain();
        chain.ChainPolicy.TrustMode = X509ChainTrustMode.CustomRootTrust;
        chain.ChainPolicy.CustomTrustStore.AddRange(trustedCertificates);
        chain.ChainPolicy.ExtraStore.AddRange(trustedCertificates);
        chain.ChainPolicy.RevocationMode = X509RevocationMode.NoCheck;

        using var serverCertificate = X509CertificateLoader.LoadCertificate(certificate.GetRawCertData());

        // Include the intermediates sent by the broker, so a CA file with only the root is sufficient.
        if (presentedChain is not null)
        {
            foreach (var element in presentedChain.ChainElements)
            {
                if (!element.Certificate.RawDataMemory.Span.SequenceEqual(serverCertificate.RawDataMemory.Span))
                    chain.ChainPolicy.ExtraStore.Add(element.Certificate);
            }
        }

        return chain.Build(serverCertificate);
    }
}
