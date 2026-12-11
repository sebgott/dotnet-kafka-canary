using dotnet_kafka_canary;
using dotnet_kafka_canary.Kafka;
using dotnet_kafka_canary.Mqtt;
using Microsoft.AspNetCore.Diagnostics.HealthChecks;
using OpenTelemetry.Resources;
using OpenTelemetry.Trace;
using Prometheus;
using CanaryKeys = dotnet_kafka_canary.Shared.CanaryKeys;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddCanaries(builder.Configuration);

builder.Services
    .AddOpenTelemetry()
    .ConfigureResource(resource => resource.AddService(
        builder.Configuration["OTEL_SERVICE_NAME"] ?? "dotnet-kafka-canary"))
    .WithTracing(tracing =>
    {
        tracing
            .AddSource(KafkaCanaryTelemetry.ActivitySourceName, MqttCanaryTelemetry.ActivitySourceName)
            .AddAspNetCoreInstrumentation(options => options.Filter = context =>
                !context.Request.Path.StartsWithSegments("/metrics") &&
                !context.Request.Path.StartsWithSegments("/health"))
            .AddHttpClientInstrumentation();

        // Export only when an OTLP endpoint is configured via the standard OTEL_* environment variables.
        if (!string.IsNullOrWhiteSpace(builder.Configuration["OTEL_EXPORTER_OTLP_ENDPOINT"]) ||
            !string.IsNullOrWhiteSpace(builder.Configuration["OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"]))
        {
            tracing.AddOtlpExporter();
        }
    });

var app = builder.Build();

// Healthy only when every enabled canary had a recent roundtrip; per-canary endpoints exist for enabled canaries.
app.MapHealthChecks("/health/ready");
if (CanaryServiceCollectionExtensions.IsKafkaEnabled(app.Configuration))
{
    app.MapHealthChecks("/health/ready/kafka", new HealthCheckOptions
    {
        Predicate = registration => registration.Tags.Contains(CanaryKeys.Kafka)
    });
}

if (CanaryServiceCollectionExtensions.IsMqttEnabled(app.Configuration))
{
    app.MapHealthChecks("/health/ready/mqtt", new HealthCheckOptions
    {
        Predicate = registration => registration.Tags.Contains(CanaryKeys.Mqtt)
    });
}
app.UseHttpsRedirection();
app.MapMetrics();

app.Run();
