using System.Diagnostics;
using dotnet_kafka_canary.Shared;
using Microsoft.Extensions.Options;
using MQTTnet;
using MQTTnet.Protocol;
using Prometheus;

namespace dotnet_kafka_canary.Mqtt;

public sealed class MqttCanaryService : BackgroundService
{
    private static readonly TimeSpan ConnectionCheckInterval = TimeSpan.FromSeconds(1);
    // Disconnect events within this window after a disconnect initiated by the canary are treated as planned.
    private static readonly TimeSpan PlannedDisconnectWindow = TimeSpan.FromSeconds(10);

    private readonly ILogger<MqttCanaryService> _logger;
    private readonly MqttOptions _options;
    private readonly MqttClientOptionsFactory _clientOptionsFactory;
    private readonly IMqttClient _client;
    private readonly CanaryState _state;

    private readonly string _topic;
    private readonly MqttQualityOfServiceLevel _qos;
    private readonly TimeSpan _consumeTimeout;
    private readonly TimeSpan _produceInterval;
    private readonly string _instanceId = Guid.NewGuid().ToString();

    private readonly InflightTracker _inflight = new(MqttCanaryMetrics.InflightMessages);

    // Serializes (re)connects with publishes, so a planned token refresh never interrupts a publish.
    private readonly SemaphoreSlim _connectionLock = new(1, 1);
    private readonly SemaphoreSlim _disconnectedSignal = new(0);
    private readonly TaskCompletionSource _firstConnectAttempt = new(TaskCreationOptions.RunContinuationsAsynchronously);

    private DateTimeOffset? _credentialsRefreshAt;
    private long _plannedDisconnectUntilTicks;

    public MqttCanaryService(
        ILogger<MqttCanaryService> logger,
        IOptions<MqttOptions> options,
        MqttClientOptionsFactory clientOptionsFactory,
        IMqttClient client,
        [FromKeyedServices(CanaryKeys.Mqtt)] CanaryState state)
    {
        _logger = logger;
        _options = options.Value;
        _clientOptionsFactory = clientOptionsFactory;
        _client = client;
        _state = state;
        _topic = _options.InstanceTopic;
        _qos = (MqttQualityOfServiceLevel)_options.Qos;
        _consumeTimeout = TimeSpan.FromMilliseconds(_options.ConsumeTimeoutMs);
        _produceInterval = TimeSpan.FromMilliseconds(_options.ProduceIntervalMs);
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _client.ApplicationMessageReceivedAsync += OnApplicationMessageReceivedAsync;
        _client.DisconnectedAsync += OnDisconnectedAsync;

        try
        {
            var connectionTask = RunConnectionLoop(stoppingToken);
            var producerTask = RunProducerLoop(stoppingToken);

            await Task.WhenAll(connectionTask, producerTask);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
        }
        finally
        {
            await DisconnectOnShutdownAsync();
            _client.ApplicationMessageReceivedAsync -= OnApplicationMessageReceivedAsync;
            _client.DisconnectedAsync -= OnDisconnectedAsync;
        }
    }

    private async Task RunConnectionLoop(CancellationToken token)
    {
        var initialBackoff = TimeSpan.FromMilliseconds(_options.ReconnectBackoffMs);
        var maxBackoff = TimeSpan.FromMilliseconds(_options.ReconnectBackoffMaxMs);
        var backoff = initialBackoff;

        while (!token.IsCancellationRequested)
        {
            if (!_client.IsConnected || IsCredentialsRefreshDue())
            {
                bool connected;
                try
                {
                    connected = await ConnectAsync(token);
                }
                finally
                {
                    _firstConnectAttempt.TrySetResult();
                }

                if (!connected)
                {
                    await Task.Delay(backoff, token);
                    backoff = TimeSpan.FromTicks(Math.Min(backoff.Ticks * 2, maxBackoff.Ticks));
                    continue;
                }

                backoff = initialBackoff;
            }

            await _disconnectedSignal.WaitAsync(ConnectionCheckInterval, token);
        }
    }

    private bool IsCredentialsRefreshDue() =>
        _credentialsRefreshAt is { } refreshAt && DateTimeOffset.UtcNow >= refreshAt;

    private async Task<bool> ConnectAsync(CancellationToken token)
    {
        var isRefresh = _client.IsConnected;

        // Fetch credentials before taking the lock or dropping the current connection, so a slow or failing
        // identity provider neither blocks publishing nor interrupts a working session.
        MqttConnectOptions connectOptions;
        try
        {
            using var timeout = CancellationTokenSource.CreateLinkedTokenSource(token);
            timeout.CancelAfter(_options.ConnectTimeoutMs);
            connectOptions = await _clientOptionsFactory.CreateAsync(timeout.Token);
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex) when (isRefresh && _client.IsConnected)
        {
            _logger.LogWarning(ex, "MQTT access token refresh failed; keeping the current connection and retrying");
            return false;
        }
        catch (Exception ex)
        {
            MqttCanaryMetrics.Failures.WithLabels(MqttFailureStage.Connect).Inc();
            LogFailure(MqttFailureStage.Connect, ex, topic: _topic);
            return false;
        }

        await _connectionLock.WaitAsync(token);
        try
        {
            if (_client.IsConnected)
            {
                _logger.LogInformation("Reconnecting to the MQTT broker to refresh the access token");
                await TryDisconnectAsync(token);
            }

            return await ConnectAndSubscribeAsync(connectOptions, token);
        }
        finally
        {
            _connectionLock.Release();
        }
    }

    private async Task<bool> ConnectAndSubscribeAsync(MqttConnectOptions connectOptions, CancellationToken token)
    {
        try
        {
            using var timeout = CancellationTokenSource.CreateLinkedTokenSource(token);
            timeout.CancelAfter(_options.ConnectTimeoutMs);

            var result = await _client.ConnectAsync(connectOptions.ClientOptions, timeout.Token);
            if (result.ResultCode != MqttClientConnectResultCode.Success)
            {
                throw new MqttCanaryOperationException(
                    string.IsNullOrEmpty(result.ReasonString) ? "Connect rejected by the broker" : result.ReasonString,
                    result.ResultCode.ToString());
            }

            _credentialsRefreshAt = GetCredentialsRefreshTime(connectOptions.CredentialsExpireOn);
            MqttCanaryMetrics.Connects.Inc();
            MqttCanaryMetrics.Connected.Set(1);
            _logger.LogInformation(
                "Connected to MQTT broker {Host}:{Port} as {ClientId} (session present: {SessionPresent})",
                _options.Host, _options.Port, _options.ClientId, result.IsSessionPresent);
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            MqttCanaryMetrics.Failures.WithLabels(MqttFailureStage.Connect).Inc();
            LogFailure(MqttFailureStage.Connect, ex, topic: _topic);
            return false;
        }

        // Always (re)subscribe: it is idempotent and recovers sessions where an earlier subscribe failed.
        try
        {
            await SubscribeAsync(token);
            return true;
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            MqttCanaryMetrics.Failures.WithLabels(MqttFailureStage.Subscribe).Inc();
            LogFailure(MqttFailureStage.Subscribe, ex, topic: _topic);
            await TryDisconnectAsync(token);
            return false;
        }
    }

    private DateTimeOffset? GetCredentialsRefreshTime(DateTimeOffset? expiresOn)
    {
        if (expiresOn is not { } expiry)
            return null;

        // Refresh ahead of expiry, but never more often than halfway through the token lifetime.
        var lifetime = expiry - DateTimeOffset.UtcNow;
        var lead = TimeSpan.FromMilliseconds(Math.Min(_options.TokenRefreshBeforeExpiryMs, lifetime.TotalMilliseconds / 2));
        return expiry - lead;
    }

    private async Task SubscribeAsync(CancellationToken token)
    {
        var subscribeOptions = new MqttClientSubscribeOptionsBuilder()
            .WithTopicFilter(filter => filter.WithTopic(_topic).WithQualityOfServiceLevel(_qos))
            .Build();

        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(token);
        timeout.CancelAfter(_options.ConnectTimeoutMs);
        var result = await _client.SubscribeAsync(subscribeOptions, timeout.Token);

        foreach (var item in result.Items)
        {
            if (item.ResultCode > MqttClientSubscribeResultCode.GrantedQoS2)
                throw new MqttCanaryOperationException("Subscribe rejected by the broker", item.ResultCode.ToString());
        }
    }

    private async Task RunProducerLoop(CancellationToken token)
    {
        await _firstConnectAttempt.Task.WaitAsync(token);

        // Fixed-rate schedule: the interval includes the time spent waiting for the broker ack.
        // Ticks missed while a publish is blocked are coalesced rather than sent in a burst.
        using var timer = new PeriodicTimer(_produceInterval);

        while (!token.IsCancellationRequested)
        {
            ExpireUnreceivedMessages();

            await _connectionLock.WaitAsync(token);
            try
            {
                if (_client.IsConnected)
                {
                    await PublishAsync(token);
                }
                else
                {
                    MqttCanaryMetrics.MessagesSkipped.Inc();
                    _logger.LogDebug("Skipping publish: not connected to the MQTT broker");
                }
            }
            finally
            {
                _connectionLock.Release();
            }

            await timer.WaitForNextTickAsync(token);
        }
    }

    private async Task PublishAsync(CancellationToken token)
    {
        var message = new CanaryMessage(_instanceId, Guid.NewGuid(), DateTime.UtcNow);

        using var activity = MqttCanaryTelemetry.StartPublishActivity(
            _topic, _options.ClientId, message.MessageId, _options.Qos);
        var inflight = _inflight.Add(message.MessageId);

        try
        {
            var mqttMessage = MqttCanaryCloudEvents.ToMqttMessage(message, _topic, _qos, activity);
            MqttCanaryTelemetry.Inject(activity, mqttMessage.UserProperties);

            using var timeout = CancellationTokenSource.CreateLinkedTokenSource(token);
            timeout.CancelAfter(_options.PublishTimeoutMs);
            var result = await _client.PublishAsync(mqttMessage, timeout.Token);
            if (!result.IsSuccess)
            {
                throw new MqttCanaryOperationException(
                    string.IsNullOrEmpty(result.ReasonString) ? "Publish rejected by the broker" : result.ReasonString,
                    result.ReasonCode.ToString());
            }

            inflight.AckedTimestamp = Stopwatch.GetTimestamp();

            MqttCanaryMetrics.MessagesPublished.Inc();
            MqttCanaryMetrics.PublishLatency.Observe(
                Stopwatch.GetElapsedTime(inflight.ProducedTimestamp, inflight.AckedTimestamp).TotalSeconds);

            _logger.LogInformation("Published {MessageId}", message.MessageId);
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            _inflight.Remove(message.MessageId);
            throw;
        }
        catch (Exception ex)
        {
            _inflight.Remove(message.MessageId);
            MqttCanaryMetrics.Failures.WithLabels(MqttFailureStage.Publish).Inc();
            RecordError(activity, ex);
            LogFailure(MqttFailureStage.Publish, ex, message.MessageId.ToString(), _topic);
        }
    }

    private Task OnApplicationMessageReceivedAsync(MqttApplicationMessageReceivedEventArgs args)
    {
        var applicationMessage = args.ApplicationMessage;
        var parentContext = MqttCanaryTelemetry.Extract(applicationMessage.UserProperties);
        using var activity = MqttCanaryTelemetry.StartProcessActivity(
            applicationMessage.Topic, _options.ClientId, parentContext);

        try
        {
            ProcessMessage(applicationMessage, activity);
        }
        catch (Exception ex)
        {
            MqttCanaryMetrics.Failures.WithLabels(MqttFailureStage.Process).Inc();
            RecordError(activity, ex);
            LogFailure(MqttFailureStage.Process, ex,
                MqttCanaryCloudEvents.GetUserProperty(applicationMessage.UserProperties, MqttCanaryCloudEvents.IdProperty),
                applicationMessage.Topic);
        }

        return Task.CompletedTask;
    }

    private void ProcessMessage(MqttApplicationMessage applicationMessage, Activity? activity)
    {
        if (!MqttCanaryCloudEvents.TryRead(applicationMessage, out var cloudEvent, out var message))
        {
            activity?.SetStatus(ActivityStatusCode.Error, "Message is not a canary CloudEvent");
            _logger.LogWarning(
                "Skipping message on {Topic}: not a binary-mode canary CloudEvent",
                applicationMessage.Topic);
            return;
        }

        activity?.SetTag("messaging.message.id", cloudEvent.Id);
        activity?.SetTag("cloudevents.event_id", cloudEvent.Id);
        activity?.SetTag("cloudevents.event_source", cloudEvent.Source?.ToString());
        activity?.SetTag("cloudevents.event_type", cloudEvent.Type);

        if (!_inflight.TryComplete(message.MessageId, out var inflight))
        {
            // E.g. messages queued in a persistent session for a previous process with the same client ID.
            _logger.LogDebug("Ignoring message {MessageId} not published by this instance", message.MessageId);
            return;
        }

        var latency = Stopwatch.GetElapsedTime(inflight.ProducedTimestamp);

        MqttCanaryMetrics.MessagesReceived.Inc();
        MqttCanaryMetrics.RoundtripLatency.Observe(latency.TotalSeconds);
        MqttCanaryMetrics.LastRoundtripTimestamp.SetToCurrentTimeUtc();

        _state.RecordSuccess();

        activity?.SetTag("mqtt_canary.roundtrip_ms", latency.TotalMilliseconds);

        _logger.LogInformation(
            "Roundtrip OK {MessageId} in {Latency} ms",
            message.MessageId,
            latency.TotalMilliseconds);
    }

    private Task OnDisconnectedAsync(MqttClientDisconnectedEventArgs args)
    {
        MqttCanaryMetrics.Connected.Set(0);

        if (args.ClientWasConnected)
        {
            var planned = DateTime.UtcNow.Ticks <= Interlocked.Exchange(ref _plannedDisconnectUntilTicks, 0);
            MqttCanaryMetrics.Disconnects.WithLabels(args.Reason.ToString()).Inc();

            if (planned)
            {
                _logger.LogInformation("Disconnected from the MQTT broker: reason={Reason}", args.Reason);
            }
            else
            {
                _logger.LogWarning(args.Exception,
                    "Disconnected from the MQTT broker: reason={Reason} reason_string={ReasonString}",
                    args.Reason, CanaryLog.SingleLine(args.ReasonString));
            }
        }

        _disconnectedSignal.Release();
        return Task.CompletedTask;
    }

    private void ExpireUnreceivedMessages()
    {
        foreach (var messageId in _inflight.RemoveExpired(_consumeTimeout))
        {
            // Messages published before the subscription is active on a new session are not delivered;
            // only count losses once a roundtrip has succeeded.
            if (!_state.HasSucceeded)
            {
                _logger.LogWarning(
                    "Message {MessageId} was not received within {Timeout} before the first roundtrip; not counted as lost",
                    messageId,
                    _consumeTimeout);
                continue;
            }

            MqttCanaryMetrics.MessagesLost.Inc();
            _logger.LogError(
                "Message {MessageId} was not received within {Timeout} after broker acknowledgement",
                messageId,
                _consumeTimeout);
        }
    }

    private MqttClientDisconnectOptions CreateDisconnectOptions() =>
        new MqttClientDisconnectOptionsBuilder()
            .WithReason(MqttClientDisconnectOptionsReason.NormalDisconnection)
            .WithSessionExpiryInterval((uint)_options.SessionExpirySeconds)
            .Build();

    private async Task TryDisconnectAsync(CancellationToken token)
    {
        try
        {
            if (!_client.IsConnected)
                return;

            // A time window rather than a flag: if the connection drops concurrently, no event may be raised for
            // this disconnect and a sticky flag would mislabel a later, unplanned disconnect.
            Interlocked.Exchange(ref _plannedDisconnectUntilTicks, (DateTime.UtcNow + PlannedDisconnectWindow).Ticks);
            await _client.DisconnectAsync(CreateDisconnectOptions(), token);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !token.IsCancellationRequested)
        {
            _logger.LogDebug(ex, "Disconnect from the MQTT broker failed");
        }
    }

    private async Task DisconnectOnShutdownAsync()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        try
        {
            await TryDisconnectAsync(timeout.Token);
        }
        catch (OperationCanceledException)
        {
            _logger.LogDebug("Disconnect from the MQTT broker timed out during shutdown");
        }

        MqttCanaryMetrics.Connected.Set(0);
    }

    private static void RecordError(Activity? activity, Exception ex)
    {
        activity?.SetStatus(ActivityStatusCode.Error, ex.Message);
        activity?.AddException(ex);
    }

    private void LogFailure(string stage, Exception exception, string? messageId = null, string? topic = null)
    {
        _logger.LogError(exception,
            "MQTT canary failure: stage={Stage} message_id={MessageId} topic={Topic} client_id={ClientId} error_type={ErrorType} reason_code={ReasonCode} reason={Reason}",
            stage, CanaryLog.SingleLine(messageId), CanaryLog.SingleLine(topic), CanaryLog.SingleLine(_options.ClientId),
            exception.GetType().Name, GetReasonCode(exception), CanaryLog.SingleLine(exception.Message));
    }

    private static string GetReasonCode(Exception exception) => exception switch
    {
        MqttCanaryOperationException operationException => operationException.ReasonCode,
        _ => "unknown"
    };

    public override void Dispose()
    {
        _connectionLock.Dispose();
        _disconnectedSignal.Dispose();
        base.Dispose();
    }
}

public sealed class MqttCanaryOperationException(string message, string reasonCode) : Exception(message)
{
    public string ReasonCode { get; } = reasonCode;
}
