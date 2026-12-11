# Connecting the MQTT canary to HiveMQ

This guide shows how to run the MQTT canary against the HiveMQ Platform in the
OT clusters (`k8s-confluent-platform`), using Entra ID JWT authentication as in
[`deployment-mqtt.yaml`](../deployment-mqtt.yaml).

| | Staging | Prod |
| --- | --- | --- |
| MQTT endpoint | `mqtt.staging.ot.eda.banenor.no:8883` | `mqtt.ot.eda.banenor.no:8883` |
| Server certificate | DigiCert (publicly trusted) | DigiCert (publicly trusted) |
| HiveMQ namespace | `hivemq-platform` | `hivemq-platform` |
| Flux Kustomization | `flux-system/hivemq-platform` | `flux-system/hivemq-platform` |
| Entra tenant (ESE JWT realm) | `572e9e76-6d35-4834-8655-e303435e11c0` | `572e9e76-6d35-4834-8655-e303435e11c0` |

The HiveMQ tenant is **not** the tenant used for the Kafka OAuth tokens in
`deployment.yaml`.

## How HiveMQ authenticates and authorizes the canary

1. The canary gets an Entra ID access token, either with client credentials
   or with Workload Identity. It sends the token as the MQTT CONNECT
   **password**. The username is the client ID (the pod name) and is not used
   for authentication.
2. The HiveMQ Enterprise Security Extension (ESE) listener pipeline is a chain
   of x509 → JWT → file realm. Without a client certificate, the connection
   goes to the JWT realm. The JWT realm checks the token signature against
   the tenant's JWKS. Tokens are accepted for 300 seconds after `exp`, then
   the client is disconnected. The canary reconnects with a fresh token before
   that happens (`MQTT__TOKENREFRESHBEFOREEXPIRYMS`).
3. ESE maps the token's `roles` claim to a role in `ese-file-realm.xml`. The
   `hivemq.canary` role allows publish and subscribe on
   `v1/canary/dotnet-mqtt-canary/#`. Each canary pod uses the topic
   `v1/canary/dotnet-mqtt-canary/<pod name>`.

> The JWT realm checks only the token signature and the role name. It does
> not check audience or issuer. Any token from this tenant that has an app
> role named `hivemq.canary` gets these permissions, so keep the role name
> unique in the tenant.

## Prerequisites

- **An image that contains the MQTT canary.** The `0.2.1` tag in the
  manifests only has the Kafka canary. Build and push a new tag:

  ```sh
  podman build -t docker.io/sebgot/kafka-canary:<new-tag> .
  podman push docker.io/sebgot/kafka-canary:<new-tag>
  ```

- **Network access** from the canary's namespace to the MQTT endpoint on TCP
  8883. Check firewalls, NSGs and egress network policies.
- **The external host name.** Use it even when the canary runs in the same
  cluster as HiveMQ. The server certificate is only valid for the external
  name, so connecting to the in-cluster service
  `hivemq-mqtts.hivemq-platform.svc` fails host name validation.
- **Entra permissions.** Either the `az` CLI with permission to manage app
  registrations and app role assignments in tenant `572e9e76-…`, or an Entra
  admin who can do steps 1–2.

## 1. Define the `hivemq.canary` app role

Define the role on the **resource** app registration. This is the app whose
Application ID URI the canary requests a token for (`MQTT__OAUTHSCOPE`).

- If an app registration already defines the HiveMQ roles used by other JWT
  clients, use that one.
- Otherwise, create a dedicated "HiveMQ API" app registration and set an
  Application ID URI on it.

In the Entra portal, open **App registrations → *HiveMQ resource app* → App
roles → Create app role** and fill in:

| Field | Value |
| --- | --- |
| Display name | `HiveMQ canary` |
| Allowed member types | **Applications** |
| Value | `hivemq.canary` |
| Description | `Publish/subscribe on v1/canary/dotnet-mqtt-canary/#` |

Write down the resource app's **Application ID URI**, for example
`api://<resource-app-client-id>`. The canary's scope is
`<Application ID URI>/.default`.

> **Warning:** `az ad app update --id <resource-app-id> --app-roles @roles.json`
> **replaces** all existing app roles. If you use it, first export the current
> roles with `az ad app show --id <resource-app-id> --query appRoles`. Then
> add the new role to that list, with a new GUID as its `id`.

## 2. Create the canary identity and assign the role

### Option A: client secret (as in `deployment-mqtt.yaml`)

```sh
TENANT=572e9e76-6d35-4834-8655-e303435e11c0
RESOURCE_APP_ID=<resource-app-client-id>

# Canary client app + service principal + secret
CANARY_APP_ID=$(az ad app create --display-name mqtt-canary --query appId -o tsv)
az ad sp create --id "$CANARY_APP_ID"
CANARY_SECRET=$(az ad app credential reset --id "$CANARY_APP_ID" --display-name mqtt-canary \
  --years 1 --query password -o tsv)

# Assign the hivemq.canary app role to the canary service principal
CANARY_SP_ID=$(az ad sp show --id "$CANARY_APP_ID" --query id -o tsv)
RESOURCE_SP_ID=$(az ad sp show --id "$RESOURCE_APP_ID" --query id -o tsv)
ROLE_ID=$(az ad sp show --id "$RESOURCE_APP_ID" \
  --query "appRoles[?value=='hivemq.canary'].id | [0]" -o tsv)
az rest --method POST \
  --uri "https://graph.microsoft.com/v1.0/servicePrincipals/$CANARY_SP_ID/appRoleAssignments" \
  --body "{\"principalId\":\"$CANARY_SP_ID\",\"resourceId\":\"$RESOURCE_SP_ID\",\"appRoleId\":\"$ROLE_ID\"}"
```

About consent:

- Assigning the app role directly, as above, counts as admin consent for this
  application permission. It requires an admin role such as Cloud Application
  Administrator.
- If you add the role as an API permission on the canary app instead, you
  must also click **Grant admin consent**.

Track when the client secret expires. After it expires, the canary logs
`stage=connect` failures and `/health/ready` reports unhealthy.

### Option B: Workload Identity (no secret)

1. Create a federated credential on a user-assigned managed identity or an
   app registration. It needs:
   - the cluster's OIDC issuer
   - subject `system:serviceaccount:<namespace>:<service-account>`
   - audience `api://AzureADTokenExchange`

   This works the same way as for
   [Kafka](../README.md#microsoft-entra-workload-identity).
2. Assign `hivemq.canary` to the identity's service principal with the same
   `az rest` call as in Option A. Set `principalId` to the identity's service
   principal object ID.
3. In `deployment-mqtt.yaml`:
   - Set `MQTT__USEWORKLOADIDENTITY=true`.
   - Remove `MQTT__OAUTHCLIENTID`, `MQTT__OAUTHCLIENTSECRET` and
     `MQTT__TOKENENDPOINT`.
   - Uncomment the `azure.workload.identity/use: "true"` pod label and
     `serviceAccountName`.
   - If the cluster's default Workload Identity tenant is not `572e9e76-…`,
     annotate the service account with
     `azure.workload.identity/tenant-id: 572e9e76-6d35-4834-8655-e303435e11c0`.

## 3. Verify the token

Request a token the same way the canary does, and check that the `roles`
claim contains `hivemq.canary`:

```sh
TOKEN=$(curl -s -X POST "https://login.microsoftonline.com/$TENANT/oauth2/v2.0/token" \
  -d grant_type=client_credentials \
  -d client_id="$CANARY_APP_ID" \
  --data-urlencode client_secret="$CANARY_SECRET" \
  --data-urlencode scope="api://<resource-app-client-id>/.default" | jq -r .access_token)

# Decode the JWT payload (base64url)
echo "$TOKEN" | cut -d. -f2 | tr '_-' '/+' | awk '{ while (length($0) % 4) $0 = $0 "="; print }' \
  | base64 -d | jq '{aud, iss, roles, exp}'
```

The output should include `"roles": ["hivemq.canary"]`. If `roles` is
missing, either the app role assignment from step 2 is missing, or the token
was requested for a different resource (wrong scope).

## 4. Add the role to HiveMQ ESE (`k8s-confluent-platform`)

Add the role to the file realm in each environment:

- `kustomization/overlays/ot/staging/hivemq/hivemq-platform/ese-file-realm.xml`
- `kustomization/overlays/ot/prod/hivemq/hivemq-platform/ese-file-realm.xml`

```xml
<role>
    <id>hivemq.canary</id>
    <permissions>
        <permission>
            <topic>v1/canary/dotnet-mqtt-canary/#</topic>
            <qos>ALL</qos>
            <activity>ALL</activity>
            <retain>NOT_RETAINED</retain>
        </permission>
    </permissions>
</role>
```

Open a PR, merge it, and let Flux apply the change:

- The file is part of the `enterprise-security-extension-config` ConfigMap,
  which `configMapGenerator` builds without a hash suffix.
- The ESE extension is configured with `supportsHotReload: true`, so HiveMQ
  does not need a restart.

```sh
# Optional: apply now instead of waiting for the Flux interval
flux reconcile kustomization hivemq-platform -n flux-system --with-source

# Check that the ConfigMap contains the role
kubectl -n hivemq-platform get configmap enterprise-security-extension-config \
  -o jsonpath='{.data.ese-file-realm\.xml}' | grep -A3 hivemq.canary
```

The kubelet can take about a minute to update the mounted ConfigMap. Check
the HiveMQ pod logs for ESE configuration errors after the reload.

## 5. Test the connection manually (optional)

Before you deploy the canary, check authentication and authorization with any
MQTT 5 client. The example below uses `mosquitto_sub`/`mosquitto_pub` and the
token from step 3. On macOS, replace `--capath /etc/ssl/certs` with
`--cafile /etc/ssl/cert.pem`.

```sh
HOST=mqtt.staging.ot.eda.banenor.no
TOPIC=v1/canary/dotnet-mqtt-canary/manual-test

mosquitto_sub -V mqttv5 -h "$HOST" -p 8883 --capath /etc/ssl/certs \
  -i manual-test-sub -u manual-test -P "$TOKEN" -t "$TOPIC" -q 1 -v &
mosquitto_pub -V mqttv5 -h "$HOST" -p 8883 --capath /etc/ssl/certs \
  -i manual-test-pub -u manual-test -P "$TOKEN" -t "$TOPIC" -q 1 -m hello
```

Expected results:

- The subscriber prints `v1/canary/dotnet-mqtt-canary/manual-test hello`.
- Publishing or subscribing to a topic outside
  `v1/canary/dotnet-mqtt-canary/#` is rejected as not authorized.
- Connecting with a bad or expired token is refused.

## 6. Deploy the canary

1. **Create the secret** in the canary namespace (Option A only). For anything
   long-lived, use your normal secret management (External Secrets, Sealed
   Secrets, …) instead of `kubectl create`:

   ```sh
   kubectl -n <canary-namespace> create secret generic mqtt-canary-app-details \
     --from-literal=clientId="$CANARY_APP_ID" \
     --from-literal=clientSecret="$CANARY_SECRET"
   ```

2. **Edit [`deployment-mqtt.yaml`](../deployment-mqtt.yaml):**
   - `image`: the new tag from the prerequisites.
   - `MQTT__OAUTHSCOPE`: `<Application ID URI>/.default` from step 1.
   - `MQTT__HOST`: change to `mqtt.ot.eda.banenor.no` for prod.
   - Keep `MQTT__CLIENTID=$(POD_NAME)`. Client IDs must be unique per pod,
     because the canary uses a persistent session. Two pods with the same ID
     keep taking over each other's session.

   To run both canaries in one pod instead, add the `MQTT__*` variables to an
   existing Kafka deployment and set `MQTT__ENABLED=true`.

3. **Apply the manifest:**

   ```sh
   kubectl -n <canary-namespace> apply -f deployment-mqtt.yaml
   ```

## 7. Verify

```sh
kubectl -n <canary-namespace> logs deploy/mqtt-canary \
  | grep -E 'Connected to MQTT|MQTT canary failure|Roundtrip OK' | head
kubectl -n <canary-namespace> port-forward deploy/mqtt-canary 8080:8080 &
curl -s localhost:8080/health/ready/mqtt        # Healthy
curl -s localhost:8080/metrics \
  | grep -E '^mqtt_canary_(connected|messages_(published|received|lost)_total)'
```

Expected:

- A log line like `Connected to MQTT broker mqtt.staging.ot.eda.banenor.no:8883 as <pod> (session present: False)`.
  Later reconnects show `session present: True`.
- `Roundtrip OK <id> in <n> ms` every `MQTT__PRODUCEINTERVALMS`.
- `mqtt_canary_connected 1`.
- `mqtt_canary_messages_published_total` and
  `mqtt_canary_messages_received_total` rise together, and
  `mqtt_canary_messages_lost_total` stays at 0.
- In HiveMQ Control Center, a client named after the pod that is subscribed
  to `v1/canary/dotnet-mqtt-canary/<pod name>`.
- Roughly once per token lifetime, the log line
  `Reconnecting to the MQTT broker to refresh the access token` followed by a
  new `Connected …` line. This is expected and is not counted as a failure.

Finally, import [`dashboards/mqtt-canary.json`](../dashboards/mqtt-canary.json)
into Grafana. The pod template's `prometheus.io/*` annotations make Prometheus
scrape `/metrics` on port 8080. The "Failure Details" panel needs the pod logs
to be shipped to Loki.

## Troubleshooting

Failures are logged as
`MQTT canary failure: stage=… error_type=… reason_code=… reason=…`.
Unexpected disconnects are logged as warnings with the MQTT reason and counted
in `mqtt_canary_disconnects_total{reason}`.

| Symptom | Likely cause |
| --- | --- |
| `stage=connect` with a timeout or `MqttCommunicationException` | No network path to `<host>:8883` (firewall or egress policy), or wrong host or port |
| `stage=connect` with a TLS or certificate error | `MQTT__HOST` does not match the server certificate (for example, you used the in-cluster service name) |
| `stage=connect` with `reason_code=BadUserNameOrPassword` or `NotAuthorized` | HiveMQ rejected the token, for example because it was issued by the wrong tenant (`MQTT__TOKENENDPOINT`) or has expired |
| `stage=connect` with an `HttpRequestException` or Azure `AuthenticationFailedException` | Getting the token failed: wrong client ID, secret or scope, an expired secret, or a Workload Identity federated credential that does not match the service account |
| `stage=subscribe reason_code=NotAuthorized` | The token has no `hivemq.canary` role (steps 2–3), the role is not in `ese-file-realm.xml` yet (step 4), or `MQTT__TOPIC` is outside `v1/canary/dotnet-mqtt-canary/#` |
| `stage=publish reason_code=NotAuthorized` | Same as the subscribe case. Also check that the role permission allows the configured `MQTT__QOS` |
| Repeated disconnects with reason `SessionTakenOver` | Another client uses the same client ID. Make `MQTT__CLIENTID` unique per pod |
| Disconnect with reason `NotAuthorized` about 5 minutes after the token expired | The token refresh failed. Look for `MQTT access token refresh failed` warnings |
| `mqtt_canary_messages_skipped_total` rising | The canary is disconnected and is not publishing. See the connect rows above |
