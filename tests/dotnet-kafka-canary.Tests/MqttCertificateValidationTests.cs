using System.Net.Security;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using dotnet_kafka_canary.Mqtt;
using Xunit;

namespace dotnet_kafka_canary.Tests;

public sealed class MqttCertificateValidationTests : IDisposable
{
    private readonly X509Certificate2 _root;
    private readonly X509Certificate2 _intermediate;
    private readonly X509Certificate2 _leaf;

    public MqttCertificateValidationTests()
    {
        _root = CreateCertificate("CN=Test Root", issuer: null, isCa: true);
        _intermediate = CreateCertificate("CN=Test Intermediate", _root, isCa: true);
        _leaf = CreateCertificate("CN=mqtt.example.com", _intermediate, isCa: false);
    }

    [Fact]
    public void TrustsLeafIssuedByIntermediateSentByBrokerWhenOnlyRootIsConfigured()
    {
        using var presented = PresentedChain(_leaf, _intermediate);

        Assert.True(MqttClientOptionsFactory.ValidateServerCertificate(
            _leaf, presented, SslPolicyErrors.RemoteCertificateChainErrors, [_root]));
    }

    [Fact]
    public void RejectsChainNotIssuedByConfiguredCa()
    {
        var otherRoot = CreateCertificate("CN=Other Root", issuer: null, isCa: true);
        using var presented = PresentedChain(_leaf, _intermediate);

        Assert.False(MqttClientOptionsFactory.ValidateServerCertificate(
            _leaf, presented, SslPolicyErrors.RemoteCertificateChainErrors, [otherRoot]));
    }

    [Fact]
    public void RejectsHostNameMismatchEvenWhenChainIsTrusted()
    {
        using var presented = PresentedChain(_leaf, _intermediate);

        Assert.False(MqttClientOptionsFactory.ValidateServerCertificate(
            _leaf,
            presented,
            SslPolicyErrors.RemoteCertificateChainErrors | SslPolicyErrors.RemoteCertificateNameMismatch,
            [_root]));
    }

    public void Dispose()
    {
        _root.Dispose();
        _intermediate.Dispose();
        _leaf.Dispose();
    }

    // Mimics the chain SslStream passes to the validation callback: built from the certificates sent by the broker.
    private static X509Chain PresentedChain(X509Certificate2 leaf, X509Certificate2 intermediate)
    {
        var chain = new X509Chain();
        chain.ChainPolicy.RevocationMode = X509RevocationMode.NoCheck;
        chain.ChainPolicy.ExtraStore.Add(intermediate);
        chain.Build(leaf);
        return chain;
    }

    private static X509Certificate2 CreateCertificate(string subject, X509Certificate2? issuer, bool isCa)
    {
        using var key = ECDsa.Create(ECCurve.NamedCurves.nistP256);
        var request = new CertificateRequest(subject, key, HashAlgorithmName.SHA256);
        request.CertificateExtensions.Add(new X509BasicConstraintsExtension(isCa, false, 0, true));
        request.CertificateExtensions.Add(new X509SubjectKeyIdentifierExtension(request.PublicKey, false));
        if (isCa)
        {
            request.CertificateExtensions.Add(new X509KeyUsageExtension(
                X509KeyUsageFlags.KeyCertSign | X509KeyUsageFlags.CrlSign, true));
        }

        var notBefore = DateTimeOffset.UtcNow.AddDays(-1);
        var notAfter = DateTimeOffset.UtcNow.AddDays(1);
        if (issuer is null)
            return request.CreateSelfSigned(notBefore, notAfter);

        using var issuerKey = issuer.GetECDsaPrivateKey()!;
        var serial = RandomNumberGenerator.GetBytes(8);
        using var certificate = request.Create(issuer.SubjectName, X509SignatureGenerator.CreateForECDsa(issuerKey),
            notBefore, notAfter, serial);
        return certificate.CopyWithPrivateKey(key);
    }
}
