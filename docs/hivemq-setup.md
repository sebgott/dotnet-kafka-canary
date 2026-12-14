# Connecting the MQTT canary to HiveMQ

This guide shows how to run the MQTT canary against the HiveMQ Platform in the
OT clusters (`k8s-confluent-platform`). The canary authenticates with an Entra
ID JWT, reusing the Kafka canary's **client identity** while requesting a
token for a different resource app, as in
[`deployment-mqtt.yaml`](../deployment-mqtt.yaml).

| | Staging | Prod |
| --- | --- | --- |
| MQTT endpoint | `mqtt.staging.ot.eda.banenor.no:8883` | `mqtt.ot.eda.banenor.no:8883` |
| Server certificate | DigiCert (publicly trusted) | DigiCert (publicly trusted) |
| HiveMQ namespace | `hivemq-platform` | `hivemq-platform` |
| Flux Kustomization | `flux-system/hivemq-platform` | `flux-system/hivemq-platform` |

The client ID, secret, token endpoint and Workload Identity selection are
shared through `KAFKA__` settings. Each canary requests its own resource scope:

| Setting | Value |
| --- | --- |
| Shared client credentials | `CANARY_CLIENTID` / `CANARY_CLIENTSECRET`, from secret `dummy-app-details` |
| Shared Workload Identity alternative | `KAFKA__USEWORKLOADIDENTITY=true`, service account `itx-sa` |
| Shared token endpoint | `KAFKA__TOKENENDPOINT`, currently `https://login.microsoftonline.com/a0662e96-1770-4f05-82d5-6a513fa8b7be/oauth2/v2.0/token` |
| Kafka resource scope | `KAFKA__OAUTHSCOPE`, `api://beee626e-b40e-442b-8629-e3563ed7982b/.default` |
| HiveMQ resource scope | `MQTT__OAUTHSCOPE`, `<HiveMQ resource app Application ID URI>/.default` |

## How HiveMQ authenticates and authorizes the canary

1. The canary uses the Kafka canary's client ID and secret (or Workload
   Identity) and token endpoint, but requests a token with
   `MQTT__OAUTHSCOPE` for the HiveMQ resource app. It sends that token as the
   MQTT CONNECT **password**. The username is the MQTT client ID (pod name)
   and is not used for authentication.
2. The HiveMQ Enterprise Security Extension (ESE) listener pipeline is a chain
   of x509 → JWT → file realm. Without a client certificate, the connection
   goes to the JWT realm.
3. The JWT realm checks the token signature using the JWKS configured for
   tenant `572e9e76-…`. It currently does not check issuer or audience. The
   token still needs to be requested for the HiveMQ resource app: Entra emits
   that app's `hivemq.canary` application role in the token's `roles` claim.
4. Tokens are accepted for 300 seconds after `exp`, then the client is
   disconnected. The canary reconnects with a fresh token before that happens
   (`MQTT__TOKENREFRESHBEFOREEXPIRYMS`).
5. ESE maps the token's `roles` claim to a role in `ese-file-realm.xml`. The
   `hivemq.canary` role allows publish and subscribe on
   `v1/canary/dotnet-mqtt-canary/#`. Each canary pod uses the topic
   `v1/canary/dotnet-mqtt-canary/<pod name>`.

So the Entra change is to define `hivemq.canary` on the HiveMQ resource app and
assign it to the Kafka canary's existing client identity. The MQTT canary then
requests a HiveMQ-scoped token; the Kafka canary continues requesting its
Kafka-scoped token.

> Because the JWT realm checks only the signature and the role, any Entra
> token with an app role named `hivemq.canary` gets these permissions. Keep
> the role name unique.
>
> If the HiveMQ resource app uses custom signing keys, the JWT realm's
> configured JWKS must be able to validate tokens signed with those keys.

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
- **Entra permissions.** You need to edit app roles on the HiveMQ resource app
  registration and assign them to the Kafka canary's service principal or
  managed identity. The HiveMQ resource app must be available to the tenant
  used by `KAFKA__TOKENENDPOINT`. If it is registered in another tenant, its
  service principal and admin consent must be provisioned in that authority
  tenant.

## 1. Add the `hivemq.canary` app role to the HiveMQ resource app

In the Entra portal, open **App registrations →
*HiveMQ resource app* → App roles → Create app role** and fill in:

| Field | Value |
| --- | --- |
| Display name | `HiveMQ canary` |
| Allowed member types | **Applications** |
| Value | `hivemq.canary` |
| Description | `Publish/subscribe on v1/canary/dotnet-mqtt-canary/#` |

> **Warning:** `az ad app update --id <app-id> --app-roles @roles.json`
> **replaces** all existing app roles. If you use it, first export the current roles with
> `az ad app show --id <app-id> --query appRoles`. Then add the new role to
> that list, with a new GUID as its `id`.

## 2. Assign the role to the Kafka canary identity

Assign the role to the service principal that the Kafka canary authenticates
as:

- **Client credentials:** the app whose client ID is in `dummy-app-details`.
- **Workload Identity:** the managed identity or app that is federated with
  the `itx-sa` service account.

```sh
RESOURCE_APP_ID=<hivemq-resource-app-client-id>
CANARY_APP_ID=$(kubectl -n <canary-namespace> get secret dummy-app-details \
  -o jsonpath='{.data.clientId}' | base64 -d)
# Workload Identity: use the client ID from the itx-sa
# azure.workload.identity/client-id annotation instead.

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
  application permission.
- If you add the role as an API permission on the canary app instead, you
  must also click **Grant admin consent**.

The Kafka canary is not affected by the new role or scope. The MQTT canary
gets a separate token for the HiveMQ resource app, using the same client
identity.

## 3. Verify the token

Request a token the same way the canary does, and check that the `roles`
claim contains `hivemq.canary`. Keep the shared client credentials and token
endpoint, but request the **HiveMQ** scope:

```sh
TENANT=a0662e96-1770-4f05-82d5-6a513fa8b7be
CANARY_SECRET=$(kubectl -n <canary-namespace> get secret dummy-app-details \
  -o jsonpath='{.data.clientSecret}' | base64 -d)

TOKEN=$(curl -s -X POST "https://login.microsoftonline.com/$TENANT/oauth2/v2.0/token" \
  -d grant_type=client_credentials \
  -d client_id="$CANARY_APP_ID" \
  --data-urlencode client_secret="$CANARY_SECRET" \
  --data-urlencode scope="api://<hivemq-resource-app-id>/.default" | jq -r .access_token)

# Decode the JWT payload (base64url)
echo "$TOKEN" | cut -d. -f2 | tr '_-' '/+' | awk '{ while (length($0) % 4) $0 = $0 "="; print }' \
  | base64 -d | jq '{aud, iss, roles, exp}'
```

The output should include `"hivemq.canary"` in `roles`, and `aud` should
identify the HiveMQ resource app (not the Kafka API). New role assignments can
take a few minutes to show up in tokens.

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

Deploy into the same namespace as the Kafka canary, so the
`dummy-app-details` secret (or the `itx-sa` service account) can be reused.
No new secret is needed.

1. **Edit [`deployment-mqtt.yaml`](../deployment-mqtt.yaml):**
   - `image`: the new tag from the prerequisites.
   - `MQTT__HOST`: change to `mqtt.ot.eda.banenor.no` for prod.
   - `MQTT__OAUTHSCOPE`: set this to the HiveMQ resource app's Application ID
     URI plus `/.default`. Leave `KAFKA__OAUTHSCOPE` set to the Kafka API
     scope; the two scopes are intentionally different.
   - **Workload Identity:**
     - Uncomment the `azure.workload.identity/use` label and
       `serviceAccountName: itx-sa`.
     - Set `KAFKA__USEWORKLOADIDENTITY=true`.
     - Remove `CANARY_CLIENTID`, `CANARY_CLIENTSECRET` and
       `KAFKA__TOKENENDPOINT`.
   - Keep `MQTT__CLIENTID=$(POD_NAME)`. Client IDs must be unique per pod,
     because the canary uses a persistent session. Two pods with the same ID
     keep taking over each other's session.

   The client identity is configured with the `KAFKA__` settings. They are
   used even though `KAFKA__ENABLED=false` in this manifest. To run both
   canaries in one pod instead, set `MQTT__ENABLED=true` in the Kafka deployment
   and add the MQTT connection settings, including `MQTT__OAUTHSCOPE`, from
   `deployment-mqtt.yaml`. No extra client credentials are needed.

2. **Apply the manifest:**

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

## Alternative: ESE file realm user (username/password)

If Entra ID is not used, the canary can authenticate as an ESE file realm user.
Steps 1–3 are then not needed.

1. Generate a password and hash it with the
   [ESE helper](https://docs.hivemq.com/hivemq-enterprise-security-extension/latest/helper.html#hash)
   using Argon2id, like the other file realm users. Use a recent ESE release;
   older helpers do not support `ARGON2ID_<memory>KB`:

   ```bash
   PASSWORD=$(openssl rand -base64 33 | tr -d '/+=\n' | cut -c1-40)
   SALT=$(openssl rand -base64 16)
   echo "$SALT"
   # -p prompts for the password; enter the value of $PASSWORD.
   java -jar hivemq-ese-helper.jar hash create -a ARGON2ID_65536KB -i 10 -s "$SALT" -p
   ```

   Use a separate password for each environment.

2. Add the user to `ese-file-realm.xml` in the staging and prod overlays. Use
   the helper's output as `password`:

   ```xml
   <user>
       <name>dotnet-mqtt-canary</name>
       <password encoding="Base64"><!-- helper output --></password>
       <iterations>10</iterations>
       <salt encoding="Base64"><!-- $SALT --></salt>
       <algorithm>ARGON2ID_65536KB</algorithm>
       <permissions>
           <permission>
               <topic>v1/canary/dotnet-mqtt-canary/#</topic>
               <qos>ALL</qos>
               <activity>ALL</activity>
               <retain>NOT_RETAINED</retain>
           </permission>
       </permissions>
   </user>
   ```

   The JWT manager does not recognize a plain username and password, so ESE
   passes the connection to the file realm.

3. Store the plain-text password in Key Vault as
   `bn-itx-mqtt-canary-<env>-password`. In `k8s-confluent-platform`, the
   `mqtt-canary-credentials` ExternalSecret
   (`base/monitoring/kafka-canary/mqtt-external-secret.yaml`) turns it into a
   Kubernetes Secret with `username` and `password` keys.

4. Configure the canary:

   ```yaml
   - name: MQTT__AUTHMODE
     value: "UsernamePassword"
   - name: MQTT__USERNAME
     valueFrom:
       secretKeyRef:
         name: mqtt-canary-credentials
         key: username
   - name: MQTT__PASSWORD
     valueFrom:
       secretKeyRef:
         name: mqtt-canary-credentials
         key: password
   ```

   Remove `MQTT__OAUTHSCOPE`. `CANARY_CLIENTID`, `CANARY_CLIENTSECRET` and the
   `KAFKA__` settings are needed only by the Kafka canary.

A `stage=connect reason_code=BadUserNameOrPassword` failure means that the
password in the Secret does not match the hash in `ese-file-realm.xml`, or that
HiveMQ has not loaded the updated realm yet.

## Troubleshooting

Failures are logged as
`MQTT canary failure: stage=… error_type=… reason_code=… reason=…`.
Unexpected disconnects are logged as warnings with the MQTT reason and counted
in `mqtt_canary_disconnects_total{reason}`.

| Symptom | Likely cause |
| --- | --- |
| `stage=connect` with a timeout or `MqttCommunicationException` | No network path to `<host>:8883` (firewall or egress policy), or wrong host or port |
| `MQTT TLS certificate rejected … chain_status=RevocationStatusUnknown … OfflineRevocation` | The pod cannot download the CA's CRL (for example, egress to `crl3.digicert.com`/`crl4.digicert.com` on port 80 is blocked). Allow that egress, or set `MQTT__CERTIFICATEREVOCATIONMODE=NoCheck` |
| `stage=connect` with a TLS or certificate error | `MQTT__HOST` does not match the server certificate (for example, you used the in-cluster service name) |
| `stage=connect` with `reason_code=BadUserNameOrPassword` or `NotAuthorized` | HiveMQ rejected the token: an invalid signature (for example, the resource app uses custom signing keys) or an expired token |
| `stage=connect` with an `HttpRequestException` or Azure `AuthenticationFailedException` | Getting the token failed: wrong client ID, secret or scope, an expired secret, or a Workload Identity federated credential that does not match the service account |
| `stage=subscribe reason_code=NotAuthorized` | The token has no `hivemq.canary` role (steps 1–3), the role is not in `ese-file-realm.xml` yet (step 4), or `MQTT__TOPIC` is outside `v1/canary/dotnet-mqtt-canary/#` |
| `stage=publish reason_code=NotAuthorized` | Same as the subscribe case. Also check that the role permission allows the configured `MQTT__QOS` |
| Repeated disconnects with reason `SessionTakenOver` | Another client uses the same client ID. Make `MQTT__CLIENTID` unique per pod |
| Disconnect with reason `NotAuthorized` about 5 minutes after the token expired | The token refresh failed. Look for `MQTT access token refresh failed` warnings |
| `mqtt_canary_messages_skipped_total` rising | The canary is disconnected and is not publishing. See the connect rows above |
