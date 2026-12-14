using System.Buffers;
using System.Diagnostics;
using System.Text;
using dotnet_kafka_canary.Mqtt;
using dotnet_kafka_canary.Shared;
using MQTTnet;
using MQTTnet.Packets;
using MQTTnet.Protocol;
using Xunit;

namespace dotnet_kafka_canary.Tests;

public sealed class MqttCanaryCloudEventsTests
{
    private const string Topic = "v1/canary/dotnet-mqtt-canary/pod-1";

    private static readonly CanaryMessage Message = new(
        "instance-1",
        Guid.Parse("7d1c4a8e-0f53-4a8e-9c7b-2d8f1e5a6b3c"),
        new DateTime(2026, 1, 2, 3, 4, 5, DateTimeKind.Utc));

    [Fact]
    public void WritesCloudEventAttributesAsUserPropertiesAndDataAsPayload()
    {
        var mqttMessage = MqttCanaryCloudEvents.ToMqttMessage(Message, Topic, MqttQualityOfServiceLevel.AtLeastOnce);

        Assert.Equal(Topic, mqttMessage.Topic);
        Assert.Equal(MqttQualityOfServiceLevel.AtLeastOnce, mqttMessage.QualityOfServiceLevel);
        Assert.Equal(CanaryCloudEvents.DataContentType, mqttMessage.ContentType);
        Assert.Equal("1.0", Property(mqttMessage, "specversion"));
        Assert.Equal(Message.MessageId.ToString(), Property(mqttMessage, "id"));
        Assert.Equal(MqttCanaryCloudEvents.EventType, Property(mqttMessage, "type"));
        Assert.Equal("urn:dotnet-mqtt-canary:instance-1", Property(mqttMessage, "source"));
        Assert.Null(Property(mqttMessage, "datacontenttype"));

        var payload = Encoding.UTF8.GetString(mqttMessage.Payload);
        Assert.DoesNotContain("specversion", payload);
        Assert.Contains(Message.MessageId.ToString(), payload);
    }

    [Fact]
    public void RoundTripsCanaryMessageWithTraceContext()
    {
        using var activity = new Activity("test").SetIdFormat(ActivityIdFormat.W3C).Start();
        activity.TraceStateString = "vendor=value";

        var mqttMessage = MqttCanaryCloudEvents.ToMqttMessage(Message, Topic, MqttQualityOfServiceLevel.AtLeastOnce, activity);
        MqttCanaryTelemetry.Inject(activity, mqttMessage.UserProperties);

        Assert.True(MqttCanaryCloudEvents.TryRead(mqttMessage, out var cloudEvent, out var data));
        Assert.Equal(Message, data);
        Assert.Equal(activity.Id, cloudEvent[CanaryCloudEvents.TraceParentAttribute]);
        Assert.Equal("vendor=value", cloudEvent[CanaryCloudEvents.TraceStateAttribute]);
        Assert.Single(mqttMessage.UserProperties, property => property.Name == "traceparent");
        Assert.Equal(activity.TraceId, MqttCanaryTelemetry.Extract(mqttMessage.UserProperties).ActivityContext.TraceId);
    }

    [Fact]
    public void IgnoresMessagesThatAreNotCanaryCloudEvents()
    {
        var plain = new MqttApplicationMessageBuilder().WithTopic(Topic).WithPayload("hello").Build();
        var otherType = MqttCanaryCloudEvents.ToMqttMessage(Message, Topic, MqttQualityOfServiceLevel.AtLeastOnce);
        otherType.UserProperties.RemoveAll(property => property.Name == "type");
        otherType.UserProperties.Add(new MqttUserProperty("type", MqttCanaryCloudEvents.Utf8("other.event")));

        Assert.False(MqttCanaryCloudEvents.TryRead(plain, out _, out _));
        Assert.False(MqttCanaryCloudEvents.TryRead(otherType, out _, out _));
    }

    [Fact]
    public void ThrowsForMalformedCanaryCloudEvents()
    {
        var mqttMessage = MqttCanaryCloudEvents.ToMqttMessage(Message, Topic, MqttQualityOfServiceLevel.AtLeastOnce);
        mqttMessage.Payload = new ReadOnlySequence<byte>(Encoding.UTF8.GetBytes("invalid json"));

        Assert.ThrowsAny<Exception>(() => MqttCanaryCloudEvents.TryRead(mqttMessage, out _, out _));
    }

    private static string? Property(MqttApplicationMessage message, string name) =>
        MqttCanaryCloudEvents.GetUserProperty(message.UserProperties, name);
}
