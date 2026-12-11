using System.Net;
using System.Net.Sockets;
using dotnet_kafka_canary.Mqtt;
using dotnet_kafka_canary.Shared;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using MQTTnet;
using MQTTnet.Protocol;
using MQTTnet.Server;
using Xunit;

namespace dotnet_kafka_canary.Tests;

/// <summary>Runs the MQTT canary against an in-process MQTTnet broker.</summary>
public sealed class MqttCanaryServiceTests
{
    private const string BaseTopic = "v1/canary/dotnet-mqtt-canary";

    [Fact]
    public async Task CompletesRoundtripThroughBroker()
    {
        await using var broker = await Broker.StartAsync();
        var state = new CanaryState();
        var receivedBefore = MqttCanaryMetrics.MessagesReceived.Value;
        var publishedBefore = MqttCanaryMetrics.MessagesPublished.Value;

        await using (var canary = await Canary.StartAsync(broker.Port, state, "roundtrip"))
        {
            await WaitUntil(() => state.HasSucceeded);

            Assert.Equal(1, MqttCanaryMetrics.Connected.Value);
            Assert.Contains(broker.Subscriptions, topic => topic == $"{BaseTopic}/roundtrip");
            Assert.Empty(canary.Logger.Failures);
        }

        Assert.True(MqttCanaryMetrics.MessagesReceived.Value > receivedBefore);
        Assert.True(MqttCanaryMetrics.MessagesPublished.Value > publishedBefore);
        Assert.Equal(0, MqttCanaryMetrics.Connected.Value);
    }

    [Fact]
    public async Task ReconnectsWithFreshAccessTokenBeforeExpiry()
    {
        var passwords = new List<string>();
        await using var broker = await Broker.StartAsync(server => server.ValidatingConnectionAsync += args =>
        {
            lock (passwords)
                passwords.Add(args.Password);
            return Task.CompletedTask;
        });
        var state = new CanaryState();
        var tokens = 0;
        var tokenProvider = new StubTokenProvider(() =>
            new OAuthToken($"token-{Interlocked.Increment(ref tokens)}", DateTimeOffset.UtcNow.AddSeconds(2)));

        await using var canary = await Canary.StartAsync(broker.Port, state, "token-refresh", tokenProvider);
        await WaitUntil(() =>
        {
            lock (passwords)
                return passwords.Count >= 2;
        });
        await WaitUntil(() => state.HasSucceeded);

        lock (passwords)
            Assert.Equal(["token-1", "token-2"], passwords.Take(2));
        Assert.Equal("token-refresh", broker.LastUserName);
        Assert.Empty(canary.Logger.Failures);
    }

    [Fact]
    public async Task KeepsConnectionWhenAccessTokenRefreshFails()
    {
        var connects = 0;
        await using var broker = await Broker.StartAsync(server => server.ValidatingConnectionAsync += _ =>
        {
            Interlocked.Increment(ref connects);
            return Task.CompletedTask;
        });
        var state = new CanaryState();
        var fetches = 0;
        var tokenProvider = new StubTokenProvider(() => Interlocked.Increment(ref fetches) == 1
            ? new OAuthToken("token-1", DateTimeOffset.UtcNow.AddSeconds(2))
            : throw new HttpRequestException("token endpoint unavailable"));

        await using var canary = await Canary.StartAsync(broker.Port, state, "token-refresh-failure", tokenProvider);
        await WaitUntil(() => Volatile.Read(ref fetches) >= 3);
        var lastSuccess = state.LastSuccessUtc;
        await WaitUntil(() => state.LastSuccessUtc > lastSuccess);

        Assert.Equal(1, Volatile.Read(ref connects));
        Assert.Empty(canary.Logger.Failures);
    }

    [Fact]
    public async Task LogsConnectFailureWithReasonCode()
    {
        await using var broker = await Broker.StartAsync(server => server.ValidatingConnectionAsync += args =>
        {
            args.ReasonCode = MqttConnectReasonCode.NotAuthorized;
            return Task.CompletedTask;
        });
        var before = MqttCanaryMetrics.Failures.WithLabels(MqttFailureStage.Connect).Value;

        await using var canary = await Canary.StartAsync(broker.Port, new CanaryState(), "connect-denied");
        var failure = await canary.Logger.FirstFailure.Task.WaitAsync(TimeSpan.FromSeconds(10));

        Assert.StartsWith("MQTT canary failure: stage=connect message_id=unknown topic=v1/canary/dotnet-mqtt-canary/connect-denied client_id=connect-denied", failure.Message);
        Assert.Contains("reason_code=NotAuthorized", failure.Message);
        Assert.True(MqttCanaryMetrics.Failures.WithLabels(MqttFailureStage.Connect).Value > before);
    }

    [Fact]
    public async Task LogsSubscribeFailureWithReasonCode()
    {
        await using var broker = await Broker.StartAsync(server => server.InterceptingSubscriptionAsync += args =>
        {
            args.Response.ReasonCode = MqttSubscribeReasonCode.NotAuthorized;
            return Task.CompletedTask;
        });

        await using var canary = await Canary.StartAsync(broker.Port, new CanaryState(), "subscribe-denied");
        var failure = await canary.Logger.FirstFailure.Task.WaitAsync(TimeSpan.FromSeconds(10));

        Assert.Contains("stage=subscribe", failure.Message);
        Assert.Contains("reason_code=NotAuthorized", failure.Message);
    }

    [Fact]
    public async Task LogsPublishFailureWithMessageIdAndReasonCode()
    {
        await using var broker = await Broker.StartAsync(server => server.InterceptingPublishAsync += args =>
        {
            args.ProcessPublish = false;
            args.Response.ReasonCode = MqttPubAckReasonCode.NotAuthorized;
            return Task.CompletedTask;
        });
        var before = MqttCanaryMetrics.Failures.WithLabels(MqttFailureStage.Publish).Value;

        await using var canary = await Canary.StartAsync(broker.Port, new CanaryState(), "publish-denied");
        var failure = await canary.Logger.FirstFailure.Task.WaitAsync(TimeSpan.FromSeconds(10));

        Assert.Contains("stage=publish", failure.Message);
        Assert.Matches(@"message_id=[0-9a-f-]{36}", failure.Message);
        Assert.Contains("reason_code=NotAuthorized", failure.Message);
        Assert.True(MqttCanaryMetrics.Failures.WithLabels(MqttFailureStage.Publish).Value > before);
    }

    private static async Task WaitUntil(Func<bool> condition)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        while (!condition())
            await Task.Delay(50, timeout.Token);
    }

    private sealed class Broker : IAsyncDisposable
    {
        private readonly MqttServer _server;

        private Broker(MqttServer server, int port)
        {
            _server = server;
            Port = port;
            _server.ValidatingConnectionAsync += args =>
            {
                LastUserName = args.UserName;
                return Task.CompletedTask;
            };
            _server.ClientSubscribedTopicAsync += args =>
            {
                lock (Subscriptions)
                    Subscriptions.Add(args.TopicFilter.Topic);
                return Task.CompletedTask;
            };
        }

        public int Port { get; }
        public string? LastUserName { get; private set; }
        public List<string> Subscriptions { get; } = [];

        public static async Task<Broker> StartAsync(Action<MqttServer>? configure = null)
        {
            var port = GetFreePort();
            var options = new MqttServerOptionsBuilder()
                .WithDefaultEndpoint()
                .WithDefaultEndpointBoundIPAddress(IPAddress.Loopback)
                .WithDefaultEndpointPort(port)
                .Build();
            var server = new MqttServerFactory().CreateMqttServer(options);
            var broker = new Broker(server, port);
            configure?.Invoke(server);
            await server.StartAsync();
            return broker;
        }

        public async ValueTask DisposeAsync()
        {
            await _server.StopAsync();
            _server.Dispose();
        }

        private static int GetFreePort()
        {
            using var listener = new TcpListener(IPAddress.Loopback, 0);
            listener.Start();
            return ((IPEndPoint)listener.LocalEndpoint).Port;
        }
    }

    private sealed class Canary : IAsyncDisposable
    {
        private readonly MqttCanaryService _service;
        private readonly IMqttClient _client;

        private Canary(MqttCanaryService service, IMqttClient client, FailureLogger logger)
        {
            _service = service;
            _client = client;
            Logger = logger;
        }

        public FailureLogger Logger { get; }

        public static async Task<Canary> StartAsync(
            int port, CanaryState state, string clientId, IOAuthTokenProvider? tokenProvider = null)
        {
            var options = new MqttOptions
            {
                Enabled = true,
                Host = "127.0.0.1",
                Port = port,
                UseTls = false,
                AuthMode = tokenProvider is null ? MqttAuthMode.None : MqttAuthMode.OAuthBearer,
                ClientId = clientId,
                Topic = BaseTopic,
                ProduceIntervalMs = 100,
                ReconnectBackoffMs = 100,
                ReconnectBackoffMaxMs = 200,
                ConnectTimeoutMs = 5_000
            };
            var logger = new FailureLogger();
            var client = new MqttClientFactory().CreateMqttClient();
            var service = new MqttCanaryService(
                logger, Options.Create(options), new MqttClientOptionsFactory(options, tokenProvider), client, state);
            await service.StartAsync(CancellationToken.None);
            return new Canary(service, client, logger);
        }

        public async ValueTask DisposeAsync()
        {
            await _service.StopAsync(CancellationToken.None);
            _service.Dispose();
            _client.Dispose();
        }
    }

    private sealed class StubTokenProvider(Func<OAuthToken> createToken) : IOAuthTokenProvider
    {
        public Task<OAuthToken> FetchTokenAsync(CancellationToken cancellationToken = default) =>
            Task.FromResult(createToken());
    }

    private sealed record LogEntry(string Message, Exception? Exception);

    private sealed class FailureLogger : ILogger<MqttCanaryService>
    {
        private const string FailurePrefix = "MQTT canary failure:";

        public TaskCompletionSource<LogEntry> FirstFailure { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public List<LogEntry> Failures { get; } = [];

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception,
            Func<TState, Exception?, string> formatter)
        {
            var message = formatter(state, exception);
            if (!message.StartsWith(FailurePrefix, StringComparison.Ordinal))
                return;

            var entry = new LogEntry(message, exception);
            lock (Failures)
                Failures.Add(entry);
            FirstFailure.TrySetResult(entry);
        }
    }
}
