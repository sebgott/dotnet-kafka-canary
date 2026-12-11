using dotnet_kafka_canary.Shared;
using Prometheus;

namespace dotnet_kafka_canary.Mqtt;

public static class MqttFailureStage
{
    public const string Connect = "connect";
    public const string Subscribe = "subscribe";
    public const string Publish = "publish";
    public const string Process = "process";

    public static readonly string[] All = [Connect, Subscribe, Publish, Process];
}

public static class MqttCanaryMetrics
{
    private static readonly double[] LatencyBuckets = CanaryMetrics.LatencyBuckets;

    public static readonly Counter MessagesPublished = Prometheus.Metrics
        .CreateCounter("mqtt_canary_messages_published_total",
            "Total messages accepted by the broker (PUBACK/PUBCOMP for QoS 1/2, sent for QoS 0)");

    public static readonly Counter MessagesReceived = Prometheus.Metrics
        .CreateCounter("mqtt_canary_messages_received_total", "Total own messages received (completed roundtrips)");

    public static readonly Counter MessagesLost = Prometheus.Metrics
        .CreateCounter("mqtt_canary_messages_lost_total",
            "Messages accepted by the broker but not received within the consume timeout");

    public static readonly Counter MessagesSkipped = Prometheus.Metrics
        .CreateCounter("mqtt_canary_messages_skipped_total",
            "Publish intervals skipped because the client was not connected");

    public static readonly Counter Failures = Prometheus.Metrics
        .CreateCounter("mqtt_canary_failures_total", "Total failures by stage",
            new CounterConfiguration { LabelNames = ["stage"] });

    public static readonly Gauge InflightMessages = Prometheus.Metrics
        .CreateGauge("mqtt_canary_inflight_messages", "Messages published but not yet received");

    public static readonly Gauge LastRoundtripTimestamp = Prometheus.Metrics
        .CreateGauge("mqtt_canary_last_roundtrip_timestamp_seconds",
            "Unix timestamp of the last successful roundtrip");

    public static readonly Histogram PublishLatency = Prometheus.Metrics
        .CreateHistogram("mqtt_canary_publish_seconds",
            "Time from publish to broker acknowledgement in seconds",
            new HistogramConfiguration { Buckets = LatencyBuckets });

    public static readonly Histogram RoundtripLatency = Prometheus.Metrics
        .CreateHistogram("mqtt_canary_roundtrip_seconds", "Time from publish to receive in seconds",
            new HistogramConfiguration { Buckets = LatencyBuckets });

    public static readonly Gauge Connected = Prometheus.Metrics
        .CreateGauge("mqtt_canary_connected", "1 when the client is connected to the broker, otherwise 0");

    public static readonly Counter Connects = Prometheus.Metrics
        .CreateCounter("mqtt_canary_connects_total", "Successful connections to the broker");

    public static readonly Counter Disconnects = Prometheus.Metrics
        .CreateCounter("mqtt_canary_disconnects_total", "Disconnects of an established connection by reason",
            new CounterConfiguration { LabelNames = ["reason"] });

    static MqttCanaryMetrics()
    {
        // Publish every stage at zero so rate() queries return data before the first failure.
        foreach (var stage in MqttFailureStage.All)
            Failures.WithLabels(stage);
    }
}
