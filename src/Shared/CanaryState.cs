namespace dotnet_kafka_canary.Shared;

/// <summary>Tracks the last successful roundtrip of a canary for health checks and loss accounting.</summary>
public sealed class CanaryState
{
    private long _lastSuccessTicks = DateTime.MinValue.Ticks;

    public DateTime LastSuccessUtc => new(Interlocked.Read(ref _lastSuccessTicks), DateTimeKind.Utc);

    public bool HasSucceeded => LastSuccessUtc != DateTime.MinValue;

    public void RecordSuccess() => Interlocked.Exchange(ref _lastSuccessTicks, DateTime.UtcNow.Ticks);
}
