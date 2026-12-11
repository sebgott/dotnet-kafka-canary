using System.Diagnostics;
using MQTTnet.Packets;
using OpenTelemetry;
using OpenTelemetry.Context.Propagation;

namespace dotnet_kafka_canary.Mqtt;

public static class MqttCanaryTelemetry
{
    public const string ActivitySourceName = "dotnet-mqtt-canary";

    public static readonly ActivitySource ActivitySource = new(ActivitySourceName);

    private static readonly TextMapPropagator Propagator = new CompositeTextMapPropagator(
    [
        new TraceContextPropagator(),
        new BaggagePropagator()
    ]);

    public static Activity? StartPublishActivity(string topic, string clientId, Guid messageId, int qos)
    {
        var activity = ActivitySource.StartActivity($"send {topic}", ActivityKind.Producer);
        if (activity is null)
            return null;

        activity.SetTag("messaging.system", "mqtt");
        activity.SetTag("messaging.operation.type", "send");
        activity.SetTag("messaging.operation.name", "publish");
        activity.SetTag("messaging.destination.name", topic);
        activity.SetTag("messaging.client.id", clientId);
        activity.SetTag("messaging.message.id", messageId.ToString());
        activity.SetTag("mqtt.qos", qos);
        activity.SetTag("cloudevents.event_id", messageId.ToString());
        activity.SetTag("cloudevents.event_type", MqttCanaryCloudEvents.EventType);
        return activity;
    }

    public static Activity? StartProcessActivity(string topic, string clientId, PropagationContext parentContext)
    {
        var activity = ActivitySource.StartActivity(
            $"process {topic}",
            ActivityKind.Consumer,
            parentContext.ActivityContext);
        if (activity is null)
            return null;

        activity.SetTag("messaging.system", "mqtt");
        activity.SetTag("messaging.operation.type", "process");
        activity.SetTag("messaging.operation.name", "process");
        activity.SetTag("messaging.destination.name", topic);
        activity.SetTag("messaging.client.id", clientId);
        return activity;
    }

    /// <summary>
    /// Writes W3C trace context (traceparent/tracestate) and baggage as user properties, replacing any
    /// existing values. In MQTT binary mode these are also the CloudEvents distributed tracing attributes.
    /// </summary>
    public static void Inject(Activity? activity, List<MqttUserProperty> userProperties)
    {
        if (activity is null)
            return;

        Propagator.Inject(
            new PropagationContext(activity.Context, Baggage.Current),
            userProperties,
            static (carrier, key, value) =>
            {
                carrier.RemoveAll(property => property.Name == key);
                carrier.Add(new MqttUserProperty(key, MqttCanaryCloudEvents.Utf8(value)));
            });
    }

    public static PropagationContext Extract(IReadOnlyList<MqttUserProperty>? userProperties)
    {
        if (userProperties is null)
            return default;

        return Propagator.Extract(default, userProperties, static (carrier, key) =>
            MqttCanaryCloudEvents.GetUserProperty(carrier, key) is { } value ? [value] : []);
    }
}
