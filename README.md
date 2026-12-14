# Kafka & MQTT Canary

This is a simple application that constantly produces and consumes to
test message throughput in Kafka and/or an MQTT broker (HiveMQ). It logs and
produces Prometheus metrics. Helpful for measuring availability and
performance. Developed to be able to be quickly alerted to issues with Kafka
and MQTT.

## Enabling canaries

Each canary runs independently and is toggled with an environment variable:

| Environment variable | Default | Description |
| --- | --- | --- |
| `KAFKA__ENABLED` | `true` | Run the Kafka canary (see [Kafka authentication](#kafka-authentication)) |
| `MQTT__ENABLED` | `false` | Run the MQTT canary (see [MQTT canary](#mqtt-canary)) |

At least one canary must be enabled; otherwise the application fails at
startup. Configuration of a disabled canary is not validated. Both canaries
can run in the same pod, or in separate deployments such as
[`deployment.yaml`](deployment.yaml) (Kafka) and
[`deployment-mqtt.yaml`](deployment-mqtt.yaml) (MQTT only).

Readiness endpoints:

| Endpoint | Healthy when |
| --- | --- |
| `/health/ready` | Every enabled canary completed a roundtrip within the last 30 seconds |
| `/health/ready/kafka` | The Kafka canary completed a roundtrip within the last 30 seconds (only mapped when enabled) |
| `/health/ready/mqtt` | The MQTT canary completed a roundtrip within the last 30 seconds (only mapped when enabled) |

## Kafka metrics

| Metric | Type | Description |
| --- | --- | --- |
| `kafka_canary_messages_produced_total` | counter | Messages acknowledged by the broker |
| `kafka_canary_messages_consumed_total` | counter | Own messages consumed (completed roundtrips) |
| `kafka_canary_messages_lost_total` | counter | Acknowledged messages not consumed within `KAFKA__CONSUMETIMEOUTMS` |
| `kafka_canary_failures_total{stage}` | counter | Failures by `stage`: `produce`, `consume` or `process` |
| `kafka_canary_inflight_messages` | gauge | Messages produced but not yet consumed |
| `kafka_canary_last_roundtrip_timestamp_seconds` | gauge | Unix time of the last successful roundtrip |
| `kafka_canary_produce_seconds` | histogram | Produce to broker acknowledgement latency |
| `kafka_canary_roundtrip_seconds` | histogram | Produce to consume latency |

Latency histograms are in seconds with exponential buckets from 1 ms to ~131 s.
Messages that expire before the first successful roundtrip (while a new
consumer group is still being positioned) are logged but not counted as lost.

## MQTT metrics

| Metric | Type | Description |
| --- | --- | --- |
| `mqtt_canary_messages_published_total` | counter | Messages acknowledged by the broker (PUBACK/PUBCOMP, or sent for QoS 0) |
| `mqtt_canary_messages_received_total` | counter | Own messages received (completed roundtrips) |
| `mqtt_canary_messages_lost_total` | counter | Acknowledged messages not received within `MQTT__CONSUMETIMEOUTMS` |
| `mqtt_canary_messages_skipped_total` | counter | Publish ticks skipped while disconnected from the broker |
| `mqtt_canary_failures_total{stage}` | counter | Failures by `stage`: `connect`, `subscribe`, `publish` or `process` |
| `mqtt_canary_inflight_messages` | gauge | Messages published but not yet received |
| `mqtt_canary_last_roundtrip_timestamp_seconds` | gauge | Unix time of the last successful roundtrip |
| `mqtt_canary_connected` | gauge | `1` while connected to the broker, otherwise `0` |
| `mqtt_canary_connects_total` | counter | Successful connects, including planned reconnects to refresh the access token |
| `mqtt_canary_disconnects_total{reason}` | counter | Disconnects by MQTT disconnect reason |
| `mqtt_canary_publish_seconds` | histogram | Publish to broker acknowledgement latency |
| `mqtt_canary_roundtrip_seconds` | histogram | Publish to receive latency |

The buckets and the "not counted as lost before the first roundtrip" rule are
the same as for Kafka.

## Project layout

```txt
src/Kafka/   Kafka canary
src/Mqtt/    MQTT canary
src/Shared/  shared CloudEvents, OAuth token, health and in-flight tracking code
tests/       unit and in-process broker tests
dashboards/  Grafana dashboards
```

Build and test everything with `dotnet test dotnet-kafka-canary.slnx`. The
container image is built from the repository root, e.g. `podman build -t kafka-canary .`

## CloudEvents

Canary messages are produced and consumed as
[CloudEvents](https://cloudevents.io/) in **binary content mode**.

### Kafka

The CloudEvent attributes are carried as Kafka headers and the message value only
contains the JSON payload:

| Header | Value |
| --- | --- |
| `ce_specversion` | `1.0` |
| `ce_id` | Canary message ID |
| `ce_source` | `urn:dotnet-kafka-canary:<instance id>` |
| `ce_type` | `dotnet.kafka.canary.message.v1` |
| `ce_time` | Produce timestamp |
| `ce_traceparent` / `ce_tracestate` | CloudEvents distributed tracing extension |
| `content-type` | `application/json` |

The Kafka message key is the CloudEvent `partitionkey` (the canary instance
ID). Messages on the topic that are not canary CloudEvents are logged, skipped
and committed.

### MQTT

Following the MQTT 5 binding, CloudEvent attributes are carried as MQTT user
properties, the data content type as the MQTT content type, and the payload
only contains the JSON data:

| MQTT 5 field | Value |
| --- | --- |
| User property `specversion` | `1.0` |
| User property `id` | Canary message ID |
| User property `source` | `urn:dotnet-mqtt-canary:<instance id>` |
| User property `type` | `dotnet.mqtt.canary.message.v1` |
| User property `time` | Publish timestamp |
| User properties `traceparent` / `tracestate` | W3C trace context / CloudEvents distributed tracing extension |
| Content type | `application/json` |

Messages that are not canary CloudEvents are logged and skipped. Canary
messages from a previous process with the same client ID (queued in a
persistent session) are ignored.

## Tracing

The canaries use OpenTelemetry tracing (activity sources `dotnet-kafka-canary`
and `dotnet-mqtt-canary`). Each produce/publish creates a `send <topic>`
producer span and each consumed message creates a `process <topic>` consumer
span. For Kafka, the trace context is propagated in the W3C
`traceparent`/`tracestate` (and `baggage`) Kafka headers, as well as the
CloudEvents `ce_traceparent` extension, which is used as a fallback when
extracting the context. For MQTT, it is carried in the `traceparent`/`tracestate`
(and `baggage`) user properties. Incoming
HTTP requests (excluding `/metrics` and `/health`) and outgoing HTTP calls,
such as OAuth token requests, are also traced.

Traces are exported over OTLP only when an endpoint is configured with the
standard OpenTelemetry environment variables, for example:

| Environment variable | Example |
| --- | --- |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | `http://otel-collector:4317` |
| `OTEL_EXPORTER_OTLP_PROTOCOL` | `grpc` (default) or `http/protobuf` |
| `OTEL_SERVICE_NAME` | `dotnet-kafka-canary` (default); `deployment-mqtt.yaml` uses `dotnet-mqtt-canary` |

## Grafana dashboard

Import [`dashboards/kafka-canary.json`](dashboards/kafka-canary.json) into
Grafana and select the Prometheus datasource. The dashboard includes
namespace, pod and cluster filters, producer and consumer throughput, failures
by stage, in-flight and lost messages, time since the last successful
roundtrip, p50/p95/p99 round-trip latency and p95 produce acknowledgement
latency. Time series queries use a 1 minute minimum step so that
`$__rate_interval` always spans several scrapes, even when pods are scraped
every 30-60 seconds.

The **Failure Details (Selected Range)** logs panel shows the stage, message ID,
topic, partition and offset when available, plus the exception type, Kafka
error code and reason for each failure counted by `kafka_canary_failures_total`.
Some consume errors are not associated with a message; unavailable fields are
shown as `unknown`. A process failure can also occur while committing a message.
Message payloads are not explicitly logged, but exception details may contain
sensitive information. Lost messages are counted separately and are not
included in this panel.

Select a Loki datasource that collects the canary's application logs. The
panel expects Loki stream labels named `cluster`, `namespace` and `pod` with
the same values as the Prometheus labels; adjust its LogQL selector if your
logging setup uses different labels. Details are available only for new logs
after deploying this version and within Loki's retention period. The log count
can differ from the approximate Prometheus `increase()` count, especially
around scrape boundaries, pod restarts or missing logs. Grafana or Loki may
also limit the number of log entries returned. If Loki is unavailable, the
same `Canary failure:` entries can be found in the application logs.

### MQTT dashboard

Import [`dashboards/mqtt-canary.json`](dashboards/mqtt-canary.json) for the
MQTT canary. It has the same layout, filters and Loki datasource as the Kafka
dashboard, based on the `mqtt_canary_*` metrics, plus a **Broker Connection**
panel (connected state per pod, connects and skipped publishes) and a
**Disconnects by Reason** panel. Its **Failure Details** panel filters
`MQTT canary failure:` log entries, which contain the stage, message ID (for
publish and process failures), topic, client ID, exception type, MQTT reason
code (e.g. `NotAuthorized`) and reason.

## Kafka authentication

The canary connects with `SASL_SSL` and supports `OAuthBearer` and
`ScramSha512`. Configuration uses the `KAFKA` section; in environment
variables, nested configuration is represented by a double underscore.

Shared settings:

| Environment variable | Default |
| --- | --- |
| `KAFKA__SASLMECHANISM` | `OAuthBearer` |
| `KAFKA__BOOTSTRAPSERVERS` | `localhost:9092` |
| `KAFKA__TOPIC` | `onprem.test.canary-data.add.v1` |
| `KAFKA__GROUPID` | `kafka-canary-group` |
| `KAFKA__PRODUCERMESSAGETIMEOUTMS` | `900000` (15 minutes) |
| `KAFKA__RETRYBACKOFFMS` | `1000` |
| `KAFKA__RETRYBACKOFFMAXMS` | `10000` |
| `KAFKA__CONSUMETIMEOUTMS` | `120000` (2 minutes) |
| `KAFKA__PRODUCEINTERVALMS` | `1000` (1 message per second) |

Each instance produces one canary message every `KAFKA__PRODUCEINTERVALMS`.
The schedule is fixed-rate, so time spent waiting for the broker
acknowledgement counts towards the interval; if an acknowledgement takes
longer than the interval, the next message is sent as soon as it completes.

The producer is idempotent and retries retriable delivery failures until the
configured message timeout expires. The default 15-minute delivery window
keeps a broker rolling update from being reported as a failed canary send while
preventing indefinite pending messages.

### OAuthBearer

By default, OAuthBearer uses client-secret authentication and requires:

```text
CANARY_CLIENTID
CANARY_CLIENTSECRET
KAFKA__TOKENENDPOINT
KAFKA__OAUTHSCOPE
```

`deployment.yaml` shows a complete OAuthBearer deployment. Store
`CANARY_CLIENTSECRET` in a Kubernetes Secret rather than directly in the
manifest.

#### Microsoft Entra Workload Identity

[`deployment-workload-identity.yaml`](deployment-workload-identity.yaml)
includes a dedicated Kubernetes service account, a deployment with
`KAFKA__USEWORKLOADIDENTITY=true`, and a Service. This mode uses Azure's
`WorkloadIdentityCredential` directly and does not fall back to a client secret
or another Azure credential.

1. Enable the cluster's OIDC issuer and
   [Microsoft Entra Workload ID](https://learn.microsoft.com/en-us/azure/aks/workload-identity-deploy-cluster).
   Create a federated identity credential on the Entra app registration or
   user-assigned managed identity. Use the cluster's OIDC issuer,
   subject `system:serviceaccount:<namespace>:kafka-canary-workload-identity`, and audience
   `api://AzureADTokenExchange`. Ensure Kafka authorizes the resulting identity
   to produce and consume on the canary topic and use its consumer group.
2. In the example manifest, replace the service account's Entra client ID,
   set `KAFKA__OAUTHSCOPE` to the Kafka API scope, and point the image at a
   build that supports Workload Identity. Adjust the broker and topic as
   needed.
3. Apply the manifest to the same namespace used in the federated subject:

   ```sh
   kubectl apply --namespace YOUR_NAMESPACE -f deployment-workload-identity.yaml
   ```

The workload identity webhook injects `AZURE_CLIENT_ID`, `AZURE_TENANT_ID`,
and `AZURE_FEDERATED_TOKEN_FILE` into newly created pods. If the identity is
in a different tenant than the cluster default, add the
`azure.workload.identity/tenant-id` annotation to the service account.

### SCRAM-SHA-512

Select SCRAM-SHA-512 and provide its credentials:

```yaml
- name: KAFKA__SASLMECHANISM
  value: "ScramSha512"
- name: KAFKA__SASLUSERNAME
  valueFrom:
    secretKeyRef:
      name: kafka-canary-scram
      key: username
- name: KAFKA__SASLPASSWORD
  valueFrom:
    secretKeyRef:
      name: kafka-canary-scram
      key: password
```

Remove the OAuth-specific variables when using SCRAM. The application
validates shared and mode-specific settings during startup and reports
missing or unsupported configuration before starting the canary.

## MQTT canary

The MQTT canary uses MQTT 5 ([MQTTnet](https://github.com/dotnet/MQTTnet)).
Each instance subscribes to and publishes on its own topic
`<MQTT__TOPIC>/<MQTT__CLIENTID>` and measures the publish → receive
roundtrip. Configuration uses the `MQTT` section:

| Environment variable | Default | Description |
| --- | --- | --- |
| `MQTT__HOST` | `localhost` | Broker host name (must match the TLS certificate) |
| `MQTT__PORT` | `8883` | Broker port |
| `MQTT__USETLS` | `true` | Use TLS; the server certificate is validated against the system trust store |
| `MQTT__CERTIFICATEREVOCATIONMODE` | `Online` | `Online`, `Offline` or `NoCheck`. `Online` needs egress to the CA's CRL/OCSP endpoints; use `NoCheck` when the pod cannot reach them |
| `MQTT__CACERTIFICATEPATH` | – | Optional PEM CA bundle trusted in addition to the system trust store; the root is sufficient when the broker sends its intermediates. The host name is always verified |
| `MQTT__CLIENTID` | `mqtt-canary-<random>` | Client ID; set to `$(POD_NAME)` so it is stable and unique per pod |
| `MQTT__TOPIC` | `v1/canary/dotnet-mqtt-canary` | Base topic (no wildcards) |
| `MQTT__QOS` | `1` | QoS for publish and subscribe (`0`, `1` or `2`) |
| `MQTT__CLEANSTART` | `false` | `false` resumes the persistent session on reconnect |
| `MQTT__SESSIONEXPIRYSECONDS` | `300` | Session expiry after disconnect |
| `MQTT__KEEPALIVESECONDS` | `30` | MQTT keep alive |
| `MQTT__CONNECTTIMEOUTMS` | `10000` | Connect and subscribe timeout |
| `MQTT__RECONNECTBACKOFFMS` / `MQTT__RECONNECTBACKOFFMAXMS` | `1000` / `30000` | Exponential reconnect backoff |
| `MQTT__PUBLISHTIMEOUTMS` | `30000` | Timeout waiting for the broker acknowledgement |
| `MQTT__CONSUMETIMEOUTMS` | `120000` (2 minutes) | Acknowledged messages not received within this time are lost |
| `MQTT__PRODUCEINTERVALMS` | `1000` (1 message per second) | Fixed-rate publish interval |
| `MQTT__TOKENREFRESHBEFOREEXPIRYMS` | `300000` (5 minutes) | Reconnect with a fresh access token this long before it expires |
| `MQTT__AUTHMODE` | `OAuthBearer` | `None`, `UsernamePassword`, `OAuthBearer` or `X509` |
| `MQTT__OAUTHSCOPE` | – | Required for `OAuthBearer`; HiveMQ resource app Application ID URI plus `/.default` (distinct from `KAFKA__OAUTHSCOPE`) |

The canary reconnects automatically. While disconnected, publish ticks are
skipped and counted in `mqtt_canary_messages_skipped_total` rather than sent
in a burst after reconnecting. With QoS ≥ 1 and a persistent session
(`MQTT__CLEANSTART=false`), messages published shortly before a reconnect are
still delivered afterwards and are not counted as lost. Use a unique client ID
per pod: two clients with the same ID take over each other's session.

### MQTT authentication

| `MQTT__AUTHMODE` | Settings |
| --- | --- |
| `OAuthBearer` | Entra ID access token as the MQTT password. Reuses the canary identity (`CANARY_CLIENTID`, `CANARY_CLIENTSECRET`, `KAFKA__TOKENENDPOINT`, or `KAFKA__USEWORKLOADIDENTITY=true`) but requests a separate HiveMQ resource token with `MQTT__OAUTHSCOPE`. Kafka uses `KAFKA__OAUTHSCOPE`. The shared identity settings are used even when `KAFKA__ENABLED=false`. When both canaries run, they use separate tokens for their respective scopes. The MQTT username is `MQTT__USERNAME`, or the client ID when unset. |
| `UsernamePassword` | `MQTT__USERNAME`, `MQTT__PASSWORD` (e.g. a HiveMQ ESE file realm user) |
| `X509` | `MQTT__CLIENTCERTIFICATEPATH`, `MQTT__CLIENTKEYPATH` (PEM, e.g. the `tls.crt`/`tls.key` of a cert-manager Secret); requires TLS. Only the leaf certificate is sent, so the broker must trust its issuer directly. |
| `None` | Anonymous (local testing only) |

HiveMQ ESE disconnects JWT-authenticated clients shortly after the token
expires. The canary therefore reconnects with a fresh token
`MQTT__TOKENREFRESHBEFOREEXPIRYMS` before expiry (at most halfway through the
token lifetime). The new token is fetched before disconnecting; if that fails,
the current connection is kept and the refresh is retried with backoff. These
planned reconnects are logged at information level,
counted in `mqtt_canary_connects_total` and, thanks to the persistent session,
do not cause lost messages. Certificates are re-read on every reconnect.

[`deployment-mqtt.yaml`](deployment-mqtt.yaml) shows an MQTT-only deployment
(`KAFKA__ENABLED=false`) that reuses the `dummy-app-details` client credentials
or the Kafka canary's Workload Identity service account (`itx-sa`) while using
its own HiveMQ scope. It also has commented alternatives for username/password
and X.509. To run both canaries in one pod, set `MQTT__ENABLED=true` in a Kafka
deployment and add the MQTT connection settings, including
`MQTT__OAUTHSCOPE`. No extra client credentials are needed.

### HiveMQ setup

For the full step-by-step guide to connecting the canary to the staging and
prod HiveMQ Platform, see [docs/hivemq-setup.md](docs/hivemq-setup.md). It
covers the Entra app role, token verification, the ESE change, deployment,
verification and troubleshooting. In short:

The HiveMQ Enterprise Security Extension authorizes JWT clients by mapping the
token's `roles` claim to a file realm role. The canary reuses the Kafka client
identity but requests a token for the separate HiveMQ resource app, so the
HiveMQ role is included in the token without changing the Kafka token scope.
To allow the canary:

1. Add the `hivemq.canary` MQTT role to `ese-file-realm.xml` with a permission
   on `v1/canary/dotnet-mqtt-canary/#` (QoS and activity `ALL`, retain
   `NOT_RETAINED`). This is done for the staging and prod overlays in
   `k8s-confluent-platform`.
2. In Entra ID, define an app role `hivemq.canary` (allowed member type:
   Applications) on the **HiveMQ resource app registration**, and assign it to
   the Kafka canary's service principal or managed identity. Set
   `MQTT__OAUTHSCOPE` to that app's Application ID URI plus `/.default`. The
   Kafka canary continues using its separate `KAFKA__OAUTHSCOPE`.
3. For X.509 authentication, ESE uses the certificate's subject CN as both
   user and role, so issue the client certificate with CN `hivemq.canary`. For
   username/password, add a file realm user with the same permission.
