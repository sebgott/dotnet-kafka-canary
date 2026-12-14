using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using CloudNative.CloudEvents;
using CloudNative.CloudEvents.Extensions;
using CloudNative.CloudEvents.Kafka;
using Confluent.Kafka;
using dotnet_kafka_canary.Shared;

namespace dotnet_kafka_canary.Kafka;

/// <summary>
/// Maps canary messages to and from binary-mode CloudEvents on Kafka: CloudEvent attributes are
/// carried as <c>ce_*</c> headers and the message value contains only the JSON data.
/// </summary>
public static class KafkaCanaryCloudEvents
{
    public const string EventType = "dotnet.kafka.canary.message.v1";
    public const string DataContentType = CanaryCloudEvents.DataContentType;

    public static readonly IReadOnlyList<CloudEventAttribute> ExtensionAttributes =
    [
        Partitioning.PartitionKeyAttribute,
        CanaryCloudEvents.TraceParentAttribute,
        CanaryCloudEvents.TraceStateAttribute
    ];

    public static Uri CreateSource(string instanceId) => new($"urn:dotnet-kafka-canary:{instanceId}");

    public static Message<string?, byte[]> ToKafkaMessage(CanaryMessage message, Activity? activity = null)
    {
        var cloudEvent = new CloudEvent(CloudEventsSpecVersion.V1_0, ExtensionAttributes)
        {
            Id = message.MessageId.ToString(),
            Source = CreateSource(message.InstanceId),
            Type = EventType,
            Time = new DateTimeOffset(DateTime.SpecifyKind(message.ProducedAtUtc, DateTimeKind.Utc)),
            DataContentType = DataContentType,
            Data = message
        };
        cloudEvent.SetPartitionKey(message.InstanceId);

        if (activity is not null)
        {
            cloudEvent[CanaryCloudEvents.TraceParentAttribute] = activity.Id;
            if (!string.IsNullOrEmpty(activity.TraceStateString))
                cloudEvent[CanaryCloudEvents.TraceStateAttribute] = activity.TraceStateString;
        }

        return cloudEvent.ToKafkaMessage(ContentMode.Binary, CanaryCloudEvents.Formatter);
    }

    public static bool TryRead(
        Message<string?, byte[]> message,
        [NotNullWhen(true)] out CloudEvent? cloudEvent,
        [NotNullWhen(true)] out CanaryMessage? data)
    {
        cloudEvent = null;
        data = null;

        if (!message.IsCloudEvent())
            return false;

        var parsed = message.ToCloudEvent(CanaryCloudEvents.Formatter, ExtensionAttributes);
        if (parsed.Data is not CanaryMessage canaryMessage)
            return false;

        cloudEvent = parsed;
        data = canaryMessage;
        return true;
    }
}
