using System.Diagnostics;
using System.Text;
using Confluent.Kafka;
using dotnet_kafka_canary.Shared;
using Microsoft.Extensions.Options;
using Prometheus;

namespace dotnet_kafka_canary.Kafka;

public class KafkaCanaryService : BackgroundService
{
    private readonly ILogger<KafkaCanaryService> _logger;

    private readonly string _topic;
    private readonly string _groupId;
    private readonly TimeSpan _consumeTimeout;
    private readonly TimeSpan _produceInterval;
    private readonly string _instanceId = Guid.NewGuid().ToString();

    private readonly IProducer<string?, byte[]> _producer;
    private readonly IConsumer<string?, byte[]> _consumer;

    private readonly InflightTracker _inflight = new(KafkaCanaryMetrics.InflightMessages);
    private readonly CanaryState _state;

    public KafkaCanaryService(
        ILogger<KafkaCanaryService> logger,
        IOptions<KafkaOptions> options,
        KafkaClients clients,
        [FromKeyedServices(CanaryKeys.Kafka)] CanaryState state)
    {
        _logger = logger;
        _state = state;
        _topic = options.Value.Topic;
        _groupId = options.Value.GroupId;
        _consumeTimeout = TimeSpan.FromMilliseconds(options.Value.ConsumeTimeoutMs);
        _produceInterval = TimeSpan.FromMilliseconds(options.Value.ProduceIntervalMs);
        _producer = clients.Producer;
        _consumer = clients.Consumer;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var producerTask = RunProducerLoop(stoppingToken);
        var consumerTask = RunConsumerLoop(stoppingToken);

        await Task.WhenAll(producerTask, consumerTask);
    }

    private async Task RunProducerLoop(CancellationToken token)
    {
        // Fixed-rate schedule: the interval includes the time spent waiting for the broker ack.
        // Ticks missed while a produce is blocked are coalesced rather than sent in a burst.
        using var timer = new PeriodicTimer(_produceInterval);

        while (!token.IsCancellationRequested)
        {
            ExpireUnconsumedMessages();

            var message = new CanaryMessage(
                _instanceId,
                Guid.NewGuid(),
                DateTime.UtcNow);

            using (var activity = KafkaCanaryTelemetry.StartProduceActivity(_topic, _instanceId, message.MessageId))
            {
                var inflight = _inflight.Add(message.MessageId);

                try
                {
                    var kafkaMessage = KafkaCanaryCloudEvents.ToKafkaMessage(message, activity);
                    KafkaCanaryTelemetry.Inject(activity, kafkaMessage.Headers);

                    var result = await _producer.ProduceAsync(_topic, kafkaMessage, token);
                    inflight.AckedTimestamp = Stopwatch.GetTimestamp();

                    activity?.SetTag("messaging.destination.partition.id", result.Partition.Value.ToString());
                    activity?.SetTag("messaging.kafka.offset", result.Offset.Value);

                    KafkaCanaryMetrics.MessagesProduced.Inc();
                    KafkaCanaryMetrics.ProduceLatency.Observe(
                        Stopwatch.GetElapsedTime(inflight.ProducedTimestamp, inflight.AckedTimestamp).TotalSeconds);

                    _logger.LogInformation("Produced {MessageId}", message.MessageId);
                }
                catch (OperationCanceledException) when (token.IsCancellationRequested)
                {
                    RemoveInflight(message.MessageId);
                    break;
                }
                catch (ProduceException<string?, byte[]> ex)
                {
                    RemoveInflight(message.MessageId);
                    KafkaCanaryMetrics.Failures.WithLabels(KafkaFailureStage.Produce).Inc();
                    RecordError(activity, ex);
                    LogFailure(KafkaFailureStage.Produce, ex, message.MessageId.ToString(), _topic);
                }
                catch (Exception ex)
                {
                    RemoveInflight(message.MessageId);
                    KafkaCanaryMetrics.Failures.WithLabels(KafkaFailureStage.Produce).Inc();
                    RecordError(activity, ex);
                    LogFailure(KafkaFailureStage.Produce, ex, message.MessageId.ToString(), _topic);
                }
            }

            await timer.WaitForNextTickAsync(token);
        }
    }

    private Task RunConsumerLoop(CancellationToken token)
    {
        return Task.Run(() =>
        {
            while (!token.IsCancellationRequested)
            {
                ConsumeResult<string?, byte[]> result;
                try
                {
                    result = _consumer.Consume(token);
                }
                catch (ConsumeException ex)
                {
                    KafkaCanaryMetrics.Failures.WithLabels(KafkaFailureStage.Consume).Inc();
                    var record = ex.ConsumerRecord;
                    LogFailure(KafkaFailureStage.Consume, ex, GetMessageId(record?.Message?.Headers),
                        record?.Topic ?? _topic, record?.Partition.Value, record?.Offset.Value);
                    continue;
                }
                catch (OperationCanceledException)
                {
                    break;
                }
                catch (Exception ex)
                {
                    KafkaCanaryMetrics.Failures.WithLabels(KafkaFailureStage.Consume).Inc();
                    LogFailure(KafkaFailureStage.Consume, ex, topic: _topic);
                    continue;
                }

                var parentContext = KafkaCanaryTelemetry.Extract(result.Message.Headers);
                using var activity = KafkaCanaryTelemetry.StartProcessActivity(result, _groupId, parentContext);

                try
                {
                    ProcessMessage(result, activity);
                    _consumer.Commit(result);
                }
                catch (Exception ex)
                {
                    KafkaCanaryMetrics.Failures.WithLabels(KafkaFailureStage.Process).Inc();
                    RecordError(activity, ex);
                    LogFailure(KafkaFailureStage.Process, ex, GetMessageId(result.Message?.Headers),
                        result.Topic, result.Partition.Value, result.Offset.Value);
                }
            }
        }, token);
    }

    private void ProcessMessage(ConsumeResult<string?, byte[]> result, Activity? activity)
    {
        if (!KafkaCanaryCloudEvents.TryRead(result.Message, out var cloudEvent, out var message))
        {
            activity?.SetStatus(ActivityStatusCode.Error, "Message is not a canary CloudEvent");
            _logger.LogWarning(
                "Skipping message at {TopicPartitionOffset}: not a binary-mode canary CloudEvent",
                result.TopicPartitionOffset);
            return;
        }

        activity?.SetTag("messaging.message.id", cloudEvent.Id);
        activity?.SetTag("cloudevents.event_id", cloudEvent.Id);
        activity?.SetTag("cloudevents.event_source", cloudEvent.Source?.ToString());
        activity?.SetTag("cloudevents.event_type", cloudEvent.Type);

        if (_inflight.TryComplete(message.MessageId, out var inflight))
        {
            var latency = Stopwatch.GetElapsedTime(inflight.ProducedTimestamp);

            KafkaCanaryMetrics.MessagesConsumed.Inc();
            KafkaCanaryMetrics.RoundtripLatency.Observe(latency.TotalSeconds);
            KafkaCanaryMetrics.LastRoundtripTimestamp.SetToCurrentTimeUtc();

            _state.RecordSuccess();

            activity?.SetTag("kafka_canary.roundtrip_ms", latency.TotalMilliseconds);

            _logger.LogInformation(
                "Roundtrip OK {MessageId} in {Latency} ms",
                message.MessageId,
                latency.TotalMilliseconds);
        }
    }

    private void ExpireUnconsumedMessages()
    {
        foreach (var messageId in _inflight.RemoveExpired(_consumeTimeout))
        {
            // With a fresh consumer group and AutoOffsetReset.Latest, messages produced before the
            // consumer is positioned are skipped; only count losses once a roundtrip has succeeded.
            if (!_state.HasSucceeded)
            {
                _logger.LogWarning(
                    "Message {MessageId} was not consumed within {Timeout} before the first roundtrip; not counted as lost",
                    messageId,
                    _consumeTimeout);
                continue;
            }

            KafkaCanaryMetrics.MessagesLost.Inc();
            _logger.LogError(
                "Message {MessageId} was not consumed within {Timeout} after broker acknowledgement",
                messageId,
                _consumeTimeout);
        }
    }

    private void RemoveInflight(Guid messageId) => _inflight.Remove(messageId);

    private static void RecordError(Activity? activity, Exception ex)
    {
        activity?.SetStatus(ActivityStatusCode.Error, ex.Message);
        activity?.AddException(ex);
    }

    private void LogFailure(
        string stage, Exception exception, string? messageId = null, string? topic = null,
        int? partition = null, long? offset = null)
    {
        _logger.LogError(exception,
            "Canary failure: stage={Stage} message_id={MessageId} topic={Topic} partition={Partition} offset={Offset} error_type={ErrorType} error_code={ErrorCode} reason={Reason}",
            stage, CanaryLog.SingleLine(messageId), CanaryLog.SingleLine(topic), partition is >= 0 ? partition.ToString() : "unknown",
            offset is >= 0 ? offset.ToString() : "unknown", exception.GetType().Name,
            exception is KafkaException kafkaException ? kafkaException.Error.Code.ToString() : "unknown",
            CanaryLog.SingleLine(exception.Message));
    }

    private static string? GetMessageId(Headers? headers) =>
        headers is not null && headers.TryGetLastBytes("ce_id", out var value) && value is not null
            ? Encoding.UTF8.GetString(value)
            : null;
}
