using System.Text.Json;
using Azure.Core;

namespace dotnet_kafka_canary.Shared;

public sealed record OAuthToken(string AccessToken, DateTimeOffset ExpiresOn);

public interface IOAuthTokenProvider
{
    Task<OAuthToken> FetchTokenAsync(CancellationToken cancellationToken = default);
}

/// <param name="Name">Client name used in logs and errors, e.g. "Kafka" or "MQTT".</param>
public sealed record OAuthClientCredentials(
    string Name,
    string ClientId,
    string ClientSecret,
    string TokenEndpoint,
    string Scope);

public sealed class ClientCredentialsTokenProvider(
    IHttpClientFactory httpClientFactory,
    OAuthClientCredentials credentials,
    ILogger<ClientCredentialsTokenProvider> logger) : IOAuthTokenProvider
{
    public async Task<OAuthToken> FetchTokenAsync(CancellationToken cancellationToken = default)
    {
        logger.LogInformation("Fetching {Client} OAuth access token", credentials.Name);

        var body = new Dictionary<string, string>
        {
            ["grant_type"] = "client_credentials",
            ["client_id"] = credentials.ClientId,
            ["client_secret"] = credentials.ClientSecret,
            ["scope"] = credentials.Scope
        };

        using var request = new HttpRequestMessage(HttpMethod.Post, credentials.TokenEndpoint)
        {
            Content = new FormUrlEncodedContent(body)
        };
        using var response = await httpClientFactory.CreateClient()
            .SendAsync(request, cancellationToken);

        if (!response.IsSuccessStatusCode)
        {
            logger.LogError(
                "{Client} OAuth token request failed with status code {StatusCode}",
                credentials.Name,
                response.StatusCode);
            throw new HttpRequestException(
                $"{credentials.Name} OAuth token request failed with status code {(int)response.StatusCode}.",
                null,
                response.StatusCode);
        }

        await using var responseStream = await response.Content.ReadAsStreamAsync(cancellationToken);
        var payload = await JsonSerializer.DeserializeAsync<JsonElement>(
            responseStream,
            cancellationToken: cancellationToken);

        var accessToken = payload.GetProperty("access_token").GetString();
        var expiresIn = payload.GetProperty("expires_in").GetInt64();

        if (string.IsNullOrWhiteSpace(accessToken) || expiresIn <= 0)
            throw new InvalidOperationException($"{credentials.Name} OAuth token response is invalid.");

        return new OAuthToken(accessToken, DateTimeOffset.UtcNow.AddSeconds(expiresIn));
    }
}

public sealed class WorkloadIdentityTokenProvider(TokenCredential credential, string scope) : IOAuthTokenProvider
{
    private readonly TokenRequestContext _request = new([scope]);

    public async Task<OAuthToken> FetchTokenAsync(CancellationToken cancellationToken = default)
    {
        var token = await credential.GetTokenAsync(_request, cancellationToken);
        return new OAuthToken(token.Token, token.ExpiresOn);
    }
}
