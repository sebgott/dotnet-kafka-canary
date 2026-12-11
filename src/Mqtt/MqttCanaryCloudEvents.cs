using System.Buffers;
using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Text;
using CloudNative.CloudEvents;
using dotnet_kafka_canary.Shared;
using MQTTnet;
using MQTTnet.Packets;
using MQTTnet.Protocol;

namespace dotnet_kafka_canary.Mqtt;

/// <summary>
/// Maps canary messages to and from binary-mode CloudEvents on MQTT 5: CloudEvent attributes are carried
/// as user properties, <c>datacontenttype</c> as the MQTT content type and the payload contains only the JSON data.
/// </summary>
public static class MqttCanaryCloudEvents
{
    public const string EventType = "dotnet.mqtt.canary.message.v1";
    public const string SpecVersionProperty = "specversion";
    public const string IdProperty = "id";

    public static readonly IReadOnlyList<CloudEventAttribute> ExtensionAttributes =
    [
        CanaryCloudEvents.TraceParentAttribute,
        CanaryCloudEvents.TraceStateAttribute
    ];

    public static Uri CreateSource(string instanceId) => new($"urn:dotnet-mqtt-canary:{instanceId}");

    public static MqttApplicationMessage ToMqttMessage(
        CanaryMessage message,
        string topic,
        MqttQualityOfServiceLevel qos,
        Activity? activity = null)
    {
        var cloudEvent = new CloudEvent(CloudEventsSpecVersion.V1_0, ExtensionAttributes)
        {
            Id = message.MessageId.ToString(),
            Source = CreateSource(message.InstanceId),
            Type = EventType,
            Time = new DateTimeOffset(DateTime.SpecifyKind(message.ProducedAtUtc, DateTimeKind.Utc)),
            DataContentType = CanaryCloudEvents.DataContentType,
            Data = message
        };

        if (activity is not null)
        {
            cloudEvent[CanaryCloudEvents.TraceParentAttribute] = activity.Id;
            if (!string.IsNullOrEmpty(activity.TraceStateString))
                cloudEvent[CanaryCloudEvents.TraceStateAttribute] = activity.TraceStateString;
        }

        var builder = new MqttApplicationMessageBuilder()
            .WithTopic(topic)
            .WithQualityOfServiceLevel(qos)
            .WithContentType(cloudEvent.DataContentType)
            .WithPayload(CanaryCloudEvents.Formatter.EncodeBinaryModeEventData(cloudEvent).ToArray())
            .WithUserProperty(SpecVersionProperty, Utf8(cloudEvent.SpecVersion.VersionId));

        foreach (var (attribute, value) in cloudEvent.GetPopulatedAttributes())
        {
            if (attribute == cloudEvent.SpecVersion.DataContentTypeAttribute)
                continue;
            builder.WithUserProperty(attribute.Name, Utf8(attribute.Format(value)));
        }

        return builder.Build();
    }

    /// <summary>
    /// Returns false for messages that are not canary CloudEvents; throws when a canary CloudEvent is malformed.
    /// </summary>
    public static bool TryRead(
        MqttApplicationMessage message,
        [NotNullWhen(true)] out CloudEvent? cloudEvent,
        [NotNullWhen(true)] out CanaryMessage? data)
    {
        cloudEvent = null;
        data = null;

        var specVersionId = GetUserProperty(message.UserProperties, SpecVersionProperty);
        if (specVersionId is null)
            return false;

        var specVersion = CloudEventsSpecVersion.FromVersionId(specVersionId)
            ?? throw new ArgumentException($"Unsupported CloudEvents spec version '{specVersionId}'.");

        var parsed = new CloudEvent(specVersion, ExtensionAttributes);
        foreach (var property in message.UserProperties!)
        {
            if (property.Name == SpecVersionProperty || !IsCloudEventAttributeName(property.Name))
                continue;
            parsed.SetAttributeFromString(property.Name, property.ReadValueAsString());
        }

        parsed.DataContentType = message.ContentType;
        if (parsed.Type != EventType)
            return false;

        CanaryCloudEvents.Formatter.DecodeBinaryModeEventData(message.Payload.ToArray(), parsed);
        if (parsed.Data is not CanaryMessage canaryMessage)
            return false;

        cloudEvent = parsed.Validate();
        data = canaryMessage;
        return true;
    }

    public static string? GetUserProperty(IReadOnlyList<MqttUserProperty>? properties, string name)
    {
        if (properties is null)
            return null;

        for (var i = properties.Count - 1; i >= 0; i--)
        {
            if (properties[i].Name == name)
                return properties[i].ReadValueAsString();
        }

        return null;
    }

    public static ReadOnlyMemory<byte> Utf8(string value) => Encoding.UTF8.GetBytes(value);

    // Skips non-CloudEvents user properties such as W3C baggage that may share the same message.
    private static bool IsCloudEventAttributeName(string name) =>
        name is not "baggage" && name.Length > 0 && name.All(c => c is >= 'a' and <= 'z' or >= '0' and <= '9');
}
