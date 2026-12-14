using CloudNative.CloudEvents;
using CloudNative.CloudEvents.SystemTextJson;

namespace dotnet_kafka_canary.Shared;

/// <summary>CloudEvents attributes and data formatter shared by the Kafka and MQTT canaries.</summary>
public static class CanaryCloudEvents
{
    public const string DataContentType = "application/json";

    // CloudEvents Distributed Tracing extension.
    public static readonly CloudEventAttribute TraceParentAttribute =
        CloudEventAttribute.CreateExtension("traceparent", CloudEventAttributeType.String);

    public static readonly CloudEventAttribute TraceStateAttribute =
        CloudEventAttribute.CreateExtension("tracestate", CloudEventAttributeType.String);

    public static readonly CloudEventFormatter Formatter = new JsonEventFormatter<CanaryMessage>();
}
