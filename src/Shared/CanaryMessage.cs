namespace dotnet_kafka_canary.Shared;

public record CanaryMessage(
    string InstanceId,
    Guid MessageId,
    DateTime ProducedAtUtc
);
