using Prometheus;

namespace dotnet_kafka_canary.Shared;

public static class CanaryMetrics
{
    // 1 ms to ~131 s.
    public static readonly double[] LatencyBuckets = Histogram.ExponentialBuckets(0.001, 2, 18);
}
