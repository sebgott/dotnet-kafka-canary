using Microsoft.Extensions.Diagnostics.HealthChecks;

namespace dotnet_kafka_canary.Shared;

public sealed class CanaryHealthCheck(CanaryState state) : IHealthCheck
{
    private static readonly TimeSpan MaxRoundtripAge = TimeSpan.FromSeconds(30);

    public Task<HealthCheckResult> CheckHealthAsync(
        HealthCheckContext context,
        CancellationToken cancellationToken = default)
    {
        if (!state.HasSucceeded)
            return Task.FromResult(HealthCheckResult.Unhealthy("No successful roundtrip yet"));

        if (DateTime.UtcNow - state.LastSuccessUtc > MaxRoundtripAge)
            return Task.FromResult(HealthCheckResult.Unhealthy("No recent successful roundtrip"));

        return Task.FromResult(HealthCheckResult.Healthy());
    }
}
