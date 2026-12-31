<p align="center">
  <img src="assets/readme-banner.svg" alt="Tether, a multi-tenant MQTT broker for Go with Keysmith device keys, Warden topic permissions and live revocation" width="100%">
</p>

# Tether: multi-tenant MQTT for Go

Tether is a multi-tenant MQTT broker for Go. Every client that connects is resolved to a tenant, devices sign in with [Keysmith](https://github.com/xraph/keysmith) keys, and [Warden](https://github.com/xraph/warden) roles decide which topics each one can publish and subscribe to. Client IDs and topics are namespaced per tenant on the server, so two of your customers can both use `sensors/pump-1/up` without ever seeing each other's messages, and revoking a key or narrowing a role takes effect on connections that are already open. You can run it as a single binary or mount it in your own [Forge](https://github.com/xraph/forge) app as an extension, with [mochi-mqtt](https://github.com/mochi-mqtt/server) doing the protocol work underneath.

[![Go 1.27+](https://img.shields.io/badge/Go-1.27%2B-00ADD8?logo=go&logoColor=white)](https://go.dev/dl/) [![CI](https://github.com/muonoai/tether/actions/workflows/ci.yml/badge.svg)](https://github.com/muonoai/tether/actions/workflows/ci.yml)

[Quick start](#quick-start) · [Features](#why-tether) · [Tenants and devices](#tenants-devices-and-roles) · [JWT clients](#users-and-apps-over-jwt) · [Forge](#use-it-with-forge) · [Cells](#run-a-cell) · [Configuration](#configuration) · [Status](#status) · [FAQ](#faq)

Tether hasn't had a release yet. The broker runs on one node or as a cell of several, and its tests pass, so pin a commit until there's a tag.

## Quick start

You need [Go 1.27 or later](https://go.dev/dl/). Build the server and give it an admin token:

```bash
git clone https://github.com/muonoai/tether.git
cd tether
go build -o tether ./cmd/tether
export TETHER_ADMIN_TOKEN="$(openssl rand -hex 32)"
./tether
```

That starts MQTT on port 1883 and the admin API on port 8080. Everything it stores goes under `./data`: a SQLite file for tenants, devices, keys and roles (PostgreSQL works too, see [below](#postgresql-for-a-cell-across-hosts)), and a Badger directory for sessions and retained messages. Ctrl-C shuts it down cleanly.

Forget the token and it won't start:

```text
tether: TETHER_ADMIN_TOKEN is empty: set it to a long random value, or pass --insecure-admin to leave the admin API and dashboard open
```

On a laptop, `--insecure-admin` is fine. On a server it hands every tenant to anyone who can reach port 8080.

Open a second terminal and export the same token there. Every admin call in this walkthrough is a POST with a JSON body, so a small helper keeps them short:

```bash
api() {
  curl -s -X POST "localhost:8080/tether/v1$1" \
    -H "Authorization: Bearer $TETHER_ADMIN_TOKEN" \
    -H 'Content-Type: application/json' -d "$2"
  echo
}

api /tenants '{"app_id":"aapp_demo","external_id":"acme","name":"Acme"}'
```

The `app_id` and `external_id` are yours. Together they map a Tether tenant to whatever your own system calls the customer. Put the `id` from the reply (it looks like `ttnt_01m5...`) in `TENANT_ID`, then create two roles and a device for each:

```bash
api /tenants/$TENANT_ID/roles '{"slug":"sensor","publish":["sensors/%c/up"]}'
api /tenants/$TENANT_ID/roles '{"slug":"monitor","subscribe":["sensors/+/up"]}'

api /tenants/$TENANT_ID/devices '{"name":"pump","client_id":"pump-1","roles":["sensor"]}'
api /tenants/$TENANT_ID/devices '{"name":"wall display","client_id":"display-1","roles":["monitor"]}'
```

`%c` expands to the client ID a device connects with, so the `sensor` role lets each pump publish to its own topic and nothing else. Each device reply carries a `username`, which is a Keysmith key ID (`akey_...`), and a `password`, which is the raw key (`tdk_live_...`). Copy both now, because this is the only time you'll see the password: put the pump's pair in `PUMP_USER` and `PUMP_PASS`, and the display's in `DISPLAY_USER` and `DISPLAY_PASS`. Tether keeps a hash, so a device that loses its key gets a new one from `POST .../devices/$DEVICE_ID/rotate`.

Now connect with any MQTT 3.1.1 or 5 client. With Mosquitto's tools, start the display in one terminal and publish from the pump in another:

```bash
mosquitto_sub -h localhost -i display-1 -u "$DISPLAY_USER" -P "$DISPLAY_PASS" -t 'sensors/+/up' -v
```

```bash
mosquitto_pub -h localhost -i pump-1 -u "$PUMP_USER" -P "$PUMP_PASS" -t sensors/pump-1/up -m 21.5
```

The display prints:

```text
sensors/pump-1/up 21.5
```

Topics are yours to name. Tether adds the tenant prefix on the way in and takes it off on the way out, which is why a second tenant can run its own `pump-1` on `sensors/pump-1/up` and neither side ever sees the other's traffic. While the broker is up, a few things are worth trying:

- Publish from the pump to `sensors/pump-2/up`. Its grant only covers its own client ID, so the message is dropped and counted in `forge_tether_acl_denials_total`. At QoS 1 or 2 a 3.1.1 client is disconnected, since that's the only refusal MQTT 3.1.1 has.
- Connect with the pump's key under a different client ID. The device is pinned to `pump-1`, so the CONNECT is refused.
- Revoke the display with `api /tenants/$TENANT_ID/devices/$DEVICE_ID/revoke '{}'`, using the `device.id` from its reply. Its open connection drops right away, not at the next reconnect.
- Publish over HTTP, for devices that can't speak MQTT. The payload is base64:

  ```bash
  curl -s -u "$PUMP_USER:$PUMP_PASS" -X POST localhost:8080/tether/v1/publish \
    -H 'Content-Type: application/json' \
    -d "{\"topic\":\"sensors/pump-1/up\",\"payload\":\"$(printf 22.0 | base64)\"}"
  ```

## Why Tether?

If you sell a connected product, sooner or later one broker carries traffic for many customers. The broker then has to know which customer each client belongs to, keep their topics apart, cut off a stolen device the moment you revoke it, and let each customer's admin see their own fleet and nobody else's. On a stock broker that tends to become an ACL file, a topic naming convention everyone has to remember, and a script that kicks clients when credentials change. In Tether the tenant is resolved when a client connects and stays attached to the connection, so every ACL check, rate limit and admin call already knows whose traffic it's looking at.

| You need | Tether gives you |
| --- | --- |
| Customers kept apart | Client IDs and topics namespaced per tenant on the server, invisible to clients, with a `$SYS` tree per tenant |
| Device credentials | Keysmith keys per device, stored hashed, with rotation, a grace window and revocation |
| Topic permissions | Warden roles with publish and subscribe filters, `%c` and `%u` placeholders, and inheritance through a parent role |
| Changes that take effect now | Revoking a key, narrowing a role or disabling a tenant reaches connections that are already open |
| People and services on the bus | Users and service accounts can connect with an [Authsome](https://github.com/xraph/authsome) JWT next to device keys |
| Per-tenant limits | Caps on connections, sessions and session expiry, and a publish rate with a burst |
| Sessions that survive a restart | Subscriptions, in-flight messages and retained messages persist in Badger on one node, or in NATS JetStream across a cell |
| More than one node | A cell of nodes over NATS JetStream: a client connects to any node, a node that dies has its sessions taken over and its wills published |
| Devices without MQTT | `POST /tether/v1/publish` with HTTP Basic auth, behind the same grants and rate limit |
| An admin API and a dashboard | A REST admin API for tenants, devices, roles, live clients, sessions and retained messages, and 36 [Forge dashboard](https://github.com/xraph/forge-dashboard) intents |
| Billing and an audit trail | Per-tenant usage metered to [Ledger](https://github.com/xraph/ledger), CONNECTs refused for a tenant whose plan doesn't cover it, and connections and admin changes recorded in [Chronicle](https://github.com/xraph/chronicle) |
| Metrics | Connections, messages in and out, auth failures by reason and ACL denials by operation |

## Tenants, devices and roles

A tenant is the pair of `app_id` and `external_id` you gave it, plus a name, an `enabled` flag and its limits. Routes for devices, roles, clients and sessions take the tenant in the path, and anything that belongs to another tenant answers 404, never the other tenant's data. You can't delete a tenant while it still has devices.

A device is a Keysmith key with a name and a list of roles, which can be empty. It can also carry an expiry and a client ID pin. Pin your devices when you can. `%c` only keeps devices apart when they're pinned, because an unpinned device can connect with any client ID it likes, another device's included, so give unpinned devices grants on `%u` instead, which expands to the username (the key ID). A device with no role can connect, and that's all it can do.

A role has a slug, publish and subscribe filters, and an optional `parent_slug` whose grants it inherits. You list a tenant's roles with `GET .../roles`, replace a role's filters with `PUT .../roles/sensor/topics` (send both `publish` and `subscribe`, with `[]` for a list you want empty), and delete one with `DELETE .../roles/sensor` once no device holds it and no other role names it as a parent.

Tether listens to Keysmith and Warden, so the changes you make reach live connections:

| You do | Open connections |
| --- | --- |
| Revoke or delete a device | Disconnected straight away. A pinned device's session is deleted too, and an unpinned device's sessions run out on their expiry |
| Rotate a key with a grace window | Connections made with the old key end when the grace window closes. Connections made with the new key stay up |
| Narrow a role's topics | Subscriptions the device no longer has a right to are removed on the spot |
| Disable a tenant | Every connection of that tenant is closed |
| Change a tenant's limits | Applied from the next message |

Limits live on the tenant, under `limits`: `max_connections`, `messages_per_second`, `burst`, `max_session_expiry`, `max_sessions` and `claim_threshold` (see [Large payloads](#large-payloads)). Zero means unlimited (for the session expiry, the broker's default), and in JSON the session expiry is a duration in nanoseconds. `max_sessions` counts open connections plus the sessions persistent clients left behind, so one tenant can't fill the node with offline sessions, though a device coming back to its own session is never refused by it. In a cell the connection and rate limits cover the whole cell. `max_connections` counts the connections the other nodes report, and each node spends a share of the tenant's message rate that follows where its connections are, rebalanced every 10 seconds, so a burst can run a little over while the shares catch up. `max_sessions` stays per node. A tenant's `max_session_expiry` can only lower the broker's cap: a 5.0 client that asks for more is told the shorter value in its CONNACK, and a 3.1.1 persistent session simply gets the cap.

## Users and apps over JWT

Devices aren't the only clients. A person or a service account can connect with a JWT that Authsome issued, once you point Tether at Authsome's keys:

```yaml
tether:
  jwt:
    jwks_url: "https://auth.example.com/.well-known/jwks.json"
    issuer: "https://auth.example.com"
    audience: ["tether"]
    # algorithms: [RS256, EdDSA, ES256]   # the default
    # refresh_interval: 10m               # the default
    # leeway: 30s                         # the default, for nbf only
```

In your own app that's `extension.WithJWT(auth.JWTConfig{...})`. Leave the block out and only device keys connect.

The client sends the JWT as the MQTT password and the token's `sub` as the username. A password with three base64url segments that starts with `ey` goes to the JWT check and anything else goes to Keysmith, so one broker takes both. Tether checks the signature against the JWKS, then `exp`, `nbf`, `iss` and `aud`, and it checks `iss` and `aud` itself because Authsome's validator doesn't. HMAC algorithms and `alg: none` are refused. The leeway covers clock skew on `nbf` only, and a connection closes with reason code 0xA0 the moment its token expires.

The tenant comes from the token's `app_id` and `org_id`, the same pair a Keysmith key carries. Warden roles assigned to the user or service account decide the topics, `%u` expands to the `sub`, and a role change reaches the open connection the same way it does for a device.

Some tokens are refused on purpose: agents and workloads, tokens bound to a DPoP key (MQTT can't carry the proof), tokens issued to a third-party OAuth client (Tether can't enforce their scope), and delegated tokens with an `act` claim, since the subject's roles say nothing about someone acting for them.

Mind the Authsome side before you turn this on. Released Authsome versions don't put `org_id` on their tokens yet, and Tether refuses a token without it, with an error that names the claim. Your tokens also need an `iss` equal to `issuer` and an `aud` that names one of your `audience` values. Nothing on the Authsome side warns you when those are wrong, so all you'll see is Tether refusing the token as bad credentials. The HTTP publish endpoint stays device-only either way.

## Use it with Forge

The binary is a small Forge app, and you can build your own. The extension needs three things in the same app: a `*grove.DB` in the container, Keysmith and Warden. Tether registers a plugin with both so that key and role changes reach live connections, which means you build Keysmith and Warden through the extension's helpers:

```go
package main

import (
	"context"
	"log"

	"github.com/xraph/forge"
	"github.com/xraph/grove"
	"github.com/xraph/grove/drivers/sqlitedriver"
	keysmithext "github.com/xraph/keysmith/extension"
	"github.com/xraph/vessel"
	wardenext "github.com/xraph/warden/extension"

	"github.com/muonoai/tether/extension"
	"github.com/muonoai/tether/store/sqlite"
)

func main() {
	drv := sqlitedriver.New()
	if err := drv.Open(context.Background(), sqlite.DSN("./tether.db")); err != nil {
		log.Fatal(err)
	}

	db, err := grove.Open(drv)
	if err != nil {
		log.Fatal(err)
	}

	app := forge.New(forge.WithAppName("my-app"))

	// Keysmith, Warden and Tether all find this database in the container.
	if err := vessel.Provide(app.Container(), func() (*grove.DB, error) { return db, nil }); err != nil {
		log.Fatal(err)
	}

	t := extension.New(extension.WithAdminMiddleware(myAdminAuth))

	for _, x := range []forge.Extension{
		t.Keysmith(keysmithext.WithDisableRoutes()),
		t.Warden(wardenext.WithDisableRoutes()),
		t,
	} {
		if err := app.RegisterExtension(x); err != nil {
			log.Fatal(err)
		}
	}

	log.Fatal(app.Run())
}
```

`myAdminAuth` is a `forge.Middleware` of yours. Tether adds no admin authentication of its own, and `Start` fails with `ErrAdminAuthRequired` when the admin routes are on and you gave it neither a middleware nor `WithInsecureAdminRoutes()`. It also fails with `ErrKeysmithNotWired` or `ErrWardenNotWired` when Keysmith or Warden were built some other way. You can turn those two checks off with `WithoutKeysmithEvents()` and `WithoutWardenEvents()`, and the price is that live connections ignore key and role changes until they reconnect.

The grove database can be SQLite or PostgreSQL, and the extension picks the matching store from the driver name. It provides `*extension.Extension` to the container, and once it has started, `Broker()` and `Services()` hand you the broker and the services behind the REST API.

For the [Forge dashboard](https://github.com/xraph/forge-dashboard), the extension registers a contract contributor with 36 intents covering tenants, devices, roles and their topic grants, live clients, sessions, subscriptions, retained messages, quotas, rates, the cell's nodes, and the cells tenants live in. Add `dashboard.NewExtension()` from `github.com/xraph/forge/extensions/dashboard` to serve it. Every intent answers `UNAUTHENTICATED` unless the request carries a signed-in user, and the dashboard's auth is off by default, so out of the box you'll see Tether's pages and their refusal. Turn the dashboard's auth on, or pass `WithInsecureDashboard()` if only people you trust can reach it.

A signed-in user only sees their own tenant: the one their session's `tenant_id` claim names if your auth provider sets it, otherwise the org of the Forge scope your auth middleware puts on the request (Authsome does this for you). Asking for another tenant gets `PERMISSION_DENIED`, and a session that names no tenant is refused outright. If your dashboard users run the whole node, pass `WithDashboardOperators()` or set `dashboard_operators: true`, and every signed-in user can reach any tenant, create, change and delete tenants, and manage the cells tenants live in.

Metrics go through the app's `forge.Metrics` and scrape from `/_/metrics` as `forge_tether_connections`, `forge_tether_messages_in_total`, `forge_tether_messages_out_total`, `forge_tether_auth_failures_total{reason}` and `forge_tether_acl_denials_total{op}`. A node in a cell adds `forge_tether_cluster_fenced`, `forge_tether_log_append_seconds`, `forge_tether_cas_lost_total`, `forge_tether_replay_messages_total`, and for pinned tenants `forge_tether_pin_redirects_total`, `forge_tether_pin_strays_total` and `forge_tether_pin_moves_total`, and metering, entitlements and audit add theirs (see [Billing and audit](#billing-and-audit)). None of them carry a tenant label.

## Run a cell

A cell is several Tether nodes that share sessions, QoS 1 and 2 messages, retained messages and shared subscriptions over [NATS JetStream](https://docs.nats.io/nats-concepts/jetstream). A device can connect to whichever node your load balancer picks and find its session there. A QoS 1 or 2 publish gets its PUBACK or PUBREC only once JetStream has stored it. When a node dies, the others notice after the lease runs out, publish the wills of the clients it held and take over its sessions as those clients reconnect.

You get the NATS underneath in one of two ways. In embedded mode each node runs its own NATS server, routed to the others, and there's nothing else to deploy. That's for cells of up to three nodes, and the binary refuses a bigger one. In external mode you run a NATS cluster (three or five JetStream servers) and the nodes connect to it, which is what you want in production and for anything past three nodes. Embedded mode stops at three because every broker restart would also be a JetStream peer leaving and joining, and you'd be cleaning that up by hand with a JetStream `peer-remove`.

### Three nodes on one machine

Each node needs its own HTTP, MQTT and route ports, so each gets its own config file. This loop writes all three, with every node routed to the other two:

```bash
for i in 1 2 3; do
  routes=""
  for j in 1 2 3; do [ "$j" != "$i" ] && routes="$routes\"nats://127.0.0.1:622$j\", "; done
  cat > node$i.yaml <<EOF
server:
  http_address: ":808$i"
tether:
  broker:
    tcp_address: ":188$i"
  cluster:
    enabled: true
    cell: demo
    embedded:
      cluster_name: demo
      cluster_listen: "127.0.0.1:622$i"
      routes: [${routes%, }]
EOF
done
```

Start each node in its own terminal, with the same `TETHER_ADMIN_TOKEN` in all three:

```bash
./tether --config node1.yaml --node-id n1
./tether --config node2.yaml --node-id n2
./tether --config node3.yaml --node-id n3
```

Give them a second or two between starts. The three share `./data/tether.db`, and SQLite won't let three processes switch a brand new file to WAL mode at the same moment (PostgreSQL has no such wait). Don't leave it much longer than that, though: a node waits for the other two before it serves anything, because JetStream needs all three to place the cell's streams, and it gives up after about 30 seconds. Each node keeps its own JetStream data under `./data/nats/<node id>`. `--node-id` can also come from `TETHER_NODE_ID`.

Now run the [quick start](#quick-start) walkthrough against any node (change `8080` to `8081` in the `api` helper) and point the two clients at different nodes:

```bash
mosquitto_sub -h localhost -p 1883 -i display-1 -u "$DISPLAY_USER" -P "$DISPLAY_PASS" -t 'sensors/+/up' -q 1 -v
```

```bash
mosquitto_pub -h localhost -p 1881 -i pump-1 -u "$PUMP_USER" -P "$PUMP_PASS" -t sensors/pump-1/up -q 1 -m 21.5
```

The pump talks to node 1 and the display hears it on node 3. If you kill a node with `kill -9`, the other two declare it dead about 26 seconds later (the 24 second lease plus 2), then publish the wills its clients left.

The routes listen on loopback here, so nothing off the machine can reach them. If you bind `cluster_listen` (or the NATS client `embedded.listen`) to a real interface, Tether won't start until you either set `embedded.user` and `embedded.password`, the same pair on every node, or set `embedded.insecure: true`. Think hard before you pick the second one. Anyone who reaches an open route port can join the cell as a NATS server and read every tenant's traffic.

The user and password only decide who gets in. Route and client traffic still crosses the wire in plain text, and embedded mode has no TLS option, so keep those ports on a network you trust.

One catch, and it only applies to SQLite: the nodes of a cell have to share their tenants, keys and roles, and a SQLite file can't be shared between machines. To spread a cell across hosts, point every node at one PostgreSQL. [PostgreSQL for a cell across hosts](#postgresql-for-a-cell-across-hosts) has the details.

### NATS you run

```yaml
tether:
  cluster:
    enabled: true
    cell: prod
    mode: external
    urls: ["nats://nats-1:4222", "nats://nats-2:4222", "nats://nats-3:4222"]
    credentials: "/etc/tether/nats.creds"
```

You give every node the same block and its own ID. With `TETHER_NODE_ID` the file can be identical on every pod, and each pod sets the variable. On start, each node creates or updates the cell's streams and buckets (`TETHER_LOG_PROD`, `TETHER_CTL_PROD` and three KV buckets), with three replicas once NATS has three servers. Their subjects aren't namespaced by cell, so if you run more than one cell, give each its own NATS account.

List every server in `urls`, even though NATS can tell a client about the rest of its cluster. Over TLS that only works from NATS 2.12 on. With an older server and one URL, the node would have nothing to fail over to, and a new cell would get one replica instead of three. A node that ends up knowing one server of a cluster logs a warning at start.

For TLS, write the URLs as `tls://`. One is enough to ask for TLS from every server in the list, so don't mix in one that only speaks plain text. Name each server by a host name or IP its certificate holds. Tether checks the certificate against the system's trusted roots, so with a private CA, add that CA to the host or image. If your servers don't have TLS, keep `nats://`: a node told to use TLS won't connect without it.

`log_max_age` is how long JetStream keeps a QoS 1 or 2 message for a session that's offline, 7 days by default. Keep `broker.max_session_expiry` at or under it. A session that stays away longer still has its subscriptions when it comes back, but the messages older than the log's age are gone, and Tether logs a warning at start when the two don't line up.

`pull_heartbeat` is how often an idle log reader or control bus hears from its JetStream consumer, 2 s by default. If a pull request goes missing on a busy NATS, the node notices after two missed heartbeats and starts the consumer over, so a lost pull costs about twice this. Lower means quicker recovery and more heartbeat traffic: one message per interval for every tenant with clients on a node. It has to stay at or under 15 s.

NATS caps every message at its `max_payload`, 1 MiB unless you change it. Tether stores a retained message as base64 inside JSON, which grows it by about a third, so in a cell the broker lowers `max_packet_size` to what still fits and logs a warning when it does. The embedded server sets `max_payload` to 4 MiB, which leaves the 1 MiB default packet size alone. With NATS you run, raise `max_payload` on your servers if you want packets close to 1 MiB.

Every node keeps one JetStream consumer on the log and one on the retained bucket for each tenant that has clients on it, so 10,000 tenants spread over three nodes can mean 30,000 consumers on each. Since 2.15, nats-server stops a stream at 1,000 consumers unless the stream or its account sets a limit, and it treats "unlimited" as no limit set. On nats-server 2.14 and later, Tether puts a limit of 1,000,000 on its own streams and buckets when a node starts, existing ones included, so you don't have to touch `default_max_consumers` on your servers. Older servers have no such default, and 2.11 and the first 2.12 releases refuse to change the limit on an existing stream, so there Tether sets none.

A few things can still get in the way:

- **Your NATS account's `max_consumers`.** If it's under 1,000,000, yours wins and Tether logs a warning at start. Leave room for tenants times nodes, plus the shared subscriptions and the sessions catching up. If the account's limits are set per replica tier, the readers and watches count against R1, and Tether only warns about the tier its streams are in.
- **Changes while the cell runs.** Tether sets the limit when a node starts, so some changes to NATS need one Tether node restarted afterwards. Until then the server's 1,000 applies.
  - *Taking a limit off the account:* restart a node after that.
  - *Putting one on the account:* reload the servers' config, restart one Tether node, and only then restart any NATS server. In the other order nats-server 2.15 can report itself unhealthy on `/healthz` until a Tether node starts.
  - *Upgrading NATS from before 2.14:* finish rolling out Tether first, then upgrade NATS, then restart a node. While 2.11 or early 2.12 servers and newer ones run side by side, this version starts and may log that it left a stream as it is, but an older Tether can fail to start.
  - *Going back to NATS 2.11 or early 2.12:* the streams keep the limit they have. This version starts on them and an older Tether doesn't.
- **Upgrading Tether.** A node that starts on an older Tether puts the 1,000 back until a newer one starts, so finish the rollout. Start a brand new cell with every node on the same version, since an older node can fail to start while a newer one is creating the streams.

At the limit, a client whose tenant the node doesn't serve yet is refused with 0x88, server unavailable (0x03 on 3.1.1). Connected clients of the tenants already on the node keep getting their messages. A new shared subscription is refused though, and a session that comes back connects but doesn't get the messages it missed until there's room. The log says `a stream is at its consumer limit` at error level, at most once a minute, with the stream's name.

A node that can't renew its lease for half of it fences itself: it drops its clients and refuses new ones until NATS answers again, so it never acts on sessions the rest of the cell may already have taken over. The extension's health check fails while that lasts, when the node's NATS connection is down, or once JetStream hasn't answered for half the lease, and it shows up in `/_/health`. Only the JetStream meta leader answers that check, so it goes quiet on every node during a leader election (4 to 9 seconds on nats-server 2.15). The half-lease grace keeps a readiness probe from pulling the whole cell out for one. `forge_tether_cluster_fenced` reads 1 at the same time.

Cell-wide limits come from a load report each node publishes every `load_interval` (2 s, at most a third of the lease). A node that stops cleanly takes its report down on the way out, so its devices can reconnect to the others straight away, and one that dies drops out after three intervals. Nodes from before this release publish no report. While you upgrade a cell node by node, the connections on the old ones don't count against the cell's limits until they're upgraded too.

### Large payloads

A big payload doesn't have to go through JetStream. Turn on the claim-check and a QoS 1 or 2 message, or a retained one, whose payload is over 512 KiB goes to object storage through [Trove](https://github.com/xraph/trove) instead. The log and the retained bucket keep a small reference, and the node that delivers the message fetches the bytes back first, so your subscribers never see the difference. You need a Trove in the app (register trove's extension, or pass `WithTrove`), and every node needs the same encryption key:

```yaml
tether:
  claim_check:
    enabled: true
    threshold: 524288        # bytes; a tenant's limits.claim_threshold beats it
    bucket: tether-claims
    encryption_key: "..."    # openssl rand -base64 32
```

Payloads are compressed with zstd and sealed with AES-256-GCM under a key derived for each tenant, and every object key carries its tenant, so a node won't fetch one tenant's object for another tenant's message. If a fetch fails, nothing is acked: a persistent session goes back to replaying from just before that message and tries again, a shared group hands the message back for later, and a retained message is fetched again in the background. A session that keeps no state (clean start) misses the message, as it would if its node couldn't deliver it at all. Log payloads stay as long as the log can hand out their reference, so once a whole hour of them is older than `log_max_age` plus two hours, the cell deletes it. Retained payloads go once no retained message points at them.

The claim-check keeps large payloads off the log and out of the retained bucket, but it doesn't raise `max_packet_size` past what NATS carries, because a QoS 0 message still travels whole.

The binary opens its own Trove from `server.claim_store.dsn`, on S3 (or anything that speaks the S3 API) or on local disk:

```yaml
server:
  claim_store:
    dsn: s3://eu-west-1/acme-tether-claims
tether:
  claim_check:
    enabled: true
```

```sh
export TETHER_CLAIM_KEY="$(openssl rand -base64 32)"   # the same on every node
```

With no key and secret in the DSN you get the AWS SDK's usual chain, so the `AWS_*` variables, `~/.aws` or the pod's role all work. For MinIO, or a DSN that does carry a secret, put the whole thing in `TETHER_CLAIM_STORE_DSN` and leave it out of the file:

```sh
export TETHER_CLAIM_STORE_DSN='s3://KEY:SECRET@us-east-1/tether-claims?endpoint=http://minio:9000&path_style=true'
```

The bucket comes from the DSN, and the node creates it when it's missing. If your role can't create buckets, make it beforehand: the node only needs to put, get, list and delete objects in it. `file:///var/lib/tether/claims` keeps the payloads on disk, which only works when every node of the cell sees the same directory, so it suits a cell on one host and not much else. `local://./data/claims` is the same thing relative to the working directory.

### PostgreSQL for a cell across hosts

By default the binary keeps tenants, devices, keys and roles in a SQLite file. That's fine for one node, or for a cell on one machine. Once the nodes live on different hosts they need a database they can all reach, so switch the driver and give every node the same PostgreSQL:

```yaml
server:
  database:
    driver: postgres
```

The connection string goes in the environment, next to the admin token:

```bash
export TETHER_ADMIN_TOKEN=...
export TETHER_DATABASE_DSN='postgres://tether:secret@db.internal:5432/tether?sslmode=require'
./tether --config node.yaml --node-id n1
```

You can put `dsn:` under `server.database` instead, but the variable wins when both are set, and it keeps the password out of anything you commit. A `postgres://` URL and key=value pairs both work, and so do pool settings like `pool_max_conns` (the default is 20 connections). Tether never prints the DSN. When it can't connect it names the user, host and database, and leaves the password out.

Create the database and a role that owns it first. Tether makes the tables itself, for Tether, keysmith and warden, before the node starts serving. Nodes can start at the same moment: they take turns on the schema, and whichever gets there second finds it already done. The turns are grove's session advisory locks, so connect straight to PostgreSQL or through a pooler in session mode. pgbouncer in transaction mode hands each statement to whatever server connection is free, and the lock and the work it guards can land on different sessions. Nothing is copied over from an existing SQLite file, so a node you switch starts with an empty database.

With `driver: postgres` the `server.sqlite_path` key is ignored and no SQLite file is made. Setting a DSN while the driver is `sqlite` is an error, since silently running on a local file would split a cell's state across hosts. `driver: postgresql` works too. We've run the tests that need a server against PostgreSQL 16 and 17. CI doesn't run them: nothing there sets `TETHER_TEST_POSTGRES`, so they skip.

### Give a large tenant nodes of its own

Every node with clients of a tenant reads that tenant's QoS 1 and 2 messages from the cell's log, all of them, whether or not its own clients match. For most tenants that's nothing. For a tenant with tens of thousands of devices spread over twenty nodes, it's the whole of its traffic read twenty times. Pinning gives a tenant like that a few nodes of its own, so its log is read there and nowhere else.

You pin a tenant in the config of the nodes you want it on:

```yaml
# p1.yaml. p2.yaml is the same with its own address.
tether:
  cluster:
    pinned_tenants: ["ttnt_01k..."]
    advertise: "p1.mqtt.example.com:8883"
```

A node that lists tenants is reserved for them, and the tenants it doesn't list belong on the nodes that list none. So you end up with two pools: the tenant's nodes, and the open nodes everyone else shares. A node can list more than one tenant if you'd like a few big tenants to share a pool. Each node announces its pins in its heartbeat, which means the cell always knows which live nodes belong to which tenant, and changing a pin is a config change and a restart of that node. Roll a pool one node at a time, like any other restart.

The routing itself happens at your load balancer. Tether only learns the tenant from the client's credentials, and by then the connection has already landed on some node. Give the pinned tenant its own hostname, `acme.mqtt.example.com` say, and point it at its pool, while everyone else keeps the shared hostname on the open nodes. Over TLS a TCP load balancer can pick the pool from SNI without terminating anything (HAProxy's `req.ssl_sni`, for one), or you can give each pool its own load balancer and DNS name. Either way your certificate has to cover every name a client connects with, the per-node names below included.

That leaves the clients your load balancer gets wrong, and this is where MQTT 5 and 3.1.1 part ways:

- A 5.0 client on a node where its tenant doesn't belong gets CONNACK 0x9C, use another server, with the Server Reference of one of its tenant's nodes. It happens straight after the client authenticates, before the node sets anything up for it. Tether sends `advertise` exactly as you wrote it, so write it the way your clients connect. Plenty of client libraries hand you the reason code and the reference and leave the reconnect to you, so check what yours does.
- A 3.1.1 client has no redirect, so it's served where it landed. Refusing it would only take the tenant offline behind a load balancer that keeps sending it back. It costs that node a reader of the tenant's log until the client leaves.
- Nothing is ever sent to a node without an `advertise`. If none of a tenant's nodes set one, its clients are served wherever they land, so redirects are something you turn on by giving nodes addresses.

`advertise` is the address a client reaches that one node at, past the load balancer: a DNS name per node, a Service per pod on Kubernetes, whatever your setup gives you. It's different on every node, so every pinned node needs its own config file, and `TETHER_NODE_ID` alone won't do.

Nodes also fix things up after the fact. Once a second each node looks for 5.0 connections that no longer belong on it, because you added a pin or a pinned node came back, and moves up to 100 of them with DISCONNECT 0x9C and a reference. A big move trickles across over a few seconds and never turns into a reconnect storm. 3.1.1 connections are never moved.

If every node of a tenant's pool goes down, the open nodes take the tenant until one of its own comes back, and then they move its 5.0 clients home. Give the pinned hostname the open nodes as a fallback (HAProxy's `backup` servers do exactly this) and the tenant stays up through it. A node that stops cleanly leaves placement straight away, and one that dies leaves it after three load intervals, 6 seconds by default. In a cell where every node lists some tenant, the tenants nobody lists are served everywhere.

Three counters tell you how well the routing works: `forge_tether_pin_redirects_total`, `forge_tether_pin_strays_total` and `forge_tether_pin_moves_total`. Redirects and moves in small numbers are normal. A steady rate of strays means 3.1.1 devices keep landing on the wrong pool, and that's one to fix at the load balancer. `nodes.list` in the dashboard contract shows each node's pins and address.

## Run several cells

One cell has a ceiling: every NATS server in it holds every QoS 0 filter of every tenant. Past that you run more cells and put each tenant in exactly one of them. Cells never talk to each other. What they share is the control plane, the one PostgreSQL database that holds tenants, devices, keys and roles, so every node of every cell knows where each tenant lives.

Turn placement on in every node's config. `default_cell` must be the same everywhere, since it's where a tenant with no cell lives:

```yaml
tether:
  cluster:
    cell: "east"
  placement:
    enabled: true
    default_cell: "east"
```

Then register each cell once. `server_reference` is where a node of another cell sends an MQTT 5 client of this cell's tenants, and `address` is where the SNI router below forwards a connection to:

```bash
curl -X POST localhost:8081/tether/v1/cells -H "Authorization: Bearer $TETHER_ADMIN_TOKEN" \
  -d '{"name": "west", "server_reference": "west.mqtt.example.com:8883", "address": "west-lb.internal:8883"}'
```

A tenant goes into a cell when you create it (`"cell": "west"`, or the default cell when you leave it out). When a client lands on the wrong cell, an MQTT 5 client gets CONNACK 0x9C, use another server, with the home cell's `server_reference`, and a client that follows server references reconnects there. MQTT 3.1.1 has no redirect, so a 3.1.1 client gets server unavailable and has to be sent to the right cell some other way. That's what SNI routing is for. Give the tenant a hostname (`"hostname": "acme.mqtt.example.com"`), point its devices at it, and route TLS by server name at your load balancer. If you'd rather not teach the balancer your tenants, any node can run an SNI router itself:

```yaml
  placement:
    router:
      listen: ":8884"
      fallback_cell: "east"
```

The router never terminates TLS. It reads the server name from the ClientHello, looks up whose hostname it is and passes the connection, still encrypted, to that cell's `address`. A name it doesn't know goes to `fallback_cell`.

### Moving a tenant

Moving a tenant is three calls:

1. `PUT /v1/tenants/{id}/cell` with `{"cell": "west"}`, on any node. The old cell disconnects the tenant's clients with 0x9D, server moved, and every other cell starts sending them to west. A node hears about it at once when the call landed in its own cell, and within `sweep_interval` (15 s) when it didn't.
2. `POST /v1/tenants/{id}/release` on a node of the old cell. It deletes the tenant's sessions, retained messages and queued QoS 1 and 2 messages there, and answers with the retained messages.
3. `POST /v1/tenants/{id}/retained/import` on a node of the new cell, with `{"messages": ...}` set to what the release returned. A topic that already has a retained message in the new cell keeps it.

The binary runs all three for you:

```sh
TETHER_ADMIN_TOKEN=... tether move-tenant --from http://east-1:8080 --to http://west-1:8080 ttnt_01h455vb4pex5vsknk084sn02q
```

`--from` is any node of the cell the tenant is in and `--to` any node of the cell it's going to. It asks both nodes which cell they're in and checks the tenant before it changes anything, and `--dry-run` stops there. The retained messages wait in `./tether-move-<tenant>.json` between the release and the import, and the file goes away once they're in. If the import fails, the file stays, and `tether move-tenant --import-only --to http://west-1:8080 <tenant>` finishes the job. If anything else fails, run the same command again and it carries on from where it stopped.

The dashboard contract covers the first two steps as `tenants.place` and `tenants.release`. The dashboard can't choose which node answers it, so `tenants.release` takes the cell you mean to empty and refuses unless the node that answers is in it. It hands back the retained messages, and you import them into the new cell with step 3.

Sessions don't move. The tenant's clients start fresh sessions in the new cell and subscribe again, and whatever was queued for an offline session in the old cell is gone once you release it. Until you do, the old cell keeps all of it, so a move you take back before step 2 loses nothing.

## Billing and audit

Tether can bill each tenant through [Ledger](https://github.com/xraph/ledger), refuse a tenant whose plan doesn't cover it, and keep an audit trail in [Chronicle](https://github.com/xraph/chronicle). The three parts are separate, and all of them are off until you turn them on:

```yaml
tether:
  metering:
    enabled: true
  entitlements:
    enabled: true
  audit:
    enabled: true
```

Each part runs only when its own `enabled` is true. Having Ledger or Chronicle in the app turns nothing on by itself, so you can run Tether next to a Ledger that bills something else and Tether won't touch it. The binary registers Ledger when metering or entitlements are on and Chronicle when audit is on, both on the binary's own database (SQLite or PostgreSQL) with their REST routes off. Their own `ledger:` and `chronicle:` sections in the same file still apply. In your own app you register them yourself, from `github.com/xraph/ledger/extension` and `github.com/xraph/chronicle/extension`, and Start fails with `ErrLedgerRequired` or `ErrChronicleRequired` when one is missing. The options are `WithMetering`, `WithEntitlements` and `WithAudit`.

Ledger and Chronicle know a tenant by its `app_id` and `external_id`, the same pair Keysmith and Warden use, so you find a tenant's usage and audit trail under the IDs your app already has. The Tether tenant ID goes in each audit event's metadata.

### What is metered

Every minute, each node sends Ledger how much each tenant grew since the last value Ledger accepted:

| Feature key | Counts |
| --- | --- |
| `tether.messages.in` | PUBLISH packets a client sent that passed the ACL and the rate limit, plus messages a device sent through `POST /tether/v1/publish` |
| `tether.messages.out` | PUBLISH packets written to a client, `$SYS` ones included |
| `tether.bytes.in` | Payload bytes of those messages in, HTTP publishes included. Topics and properties don't count |
| `tether.bytes.out` | Payload bytes of those messages out |
| `tether.connection.minutes` | Whole minutes of open connections, summed. The remainder carries to the next window |

You can rename any key under `metering.features`, and an empty one turns that meter off. Messages you publish yourself through `Broker().Publish` aren't billed. Retained messages aren't metered.

Every delta goes to Ledger with an idempotency key made of the node, the broker's start time, the window number, the tenant and the feature. If Ledger's buffer is full or the call fails, nothing moves: the next window sends both windows' growth under a new key. A key Ledger has already seen is counted once. What a crashed node hadn't sent yet is lost, which is at most one interval of that node's traffic.

### What a tenant sees when it isn't entitled

With entitlements on, a CONNECT asks Ledger whether the tenant's plan includes every feature in `entitlements.features` (by default just `tether.access`, a boolean feature on your plan). A tenant missing one is refused with CONNACK 0x97, quota exceeded. MQTT 3.1.1 has no such code, so a 3.1.1 client gets 0x03, server unavailable. Each node checks its live tenants again every minute, and a tenant that has lost its plan has every connection on that node closed with 0x97 (a 5.0 client gets a DISCONNECT carrying it first). HTTP publishes follow the same rule: `POST /tether/v1/publish` from a tenant that isn't entitled gets 403 `not entitled`, and 503 when the check fails.

That means every tenant needs a Ledger subscription before you turn entitlements on, on a plan that has the features you listed. You make plans and subscriptions through Ledger's dashboard pages or its Go API (`CreatePlan`, `ActivatePlan`, `CreateSubscription`), under the tenant's `app_id` and `external_id`. Turn entitlements on first and every tenant is refused, since none of them has a plan yet.

Soft limits keep running: Ledger answers a soft-limit feature over its limit as allowed. For a hard cap on traffic, list the metered feature too, say `tether.messages.in` with a hard limit on the plan, and the tenant is cut off once Ledger counts past it. You need metering on as well for that: without it Ledger never hears about the traffic, and the cap never fills. It isn't instant. Usage reaches Ledger once a minute and the check runs once a minute, so expect a tenant to run a minute or two of traffic past its cap before you see it disconnected.

A tenant whose answer Tether already holds connects at normal speed, and the answer is refreshed in the background. Only a tenant Tether has never asked about waits on Ledger, for two seconds at most (`check_timeout`). When Ledger is unreachable, a tenant keeps its last answer for ten minutes (`fail_open`), and a tenant with no answer yet is let in for as long as the node's checks have been failing for under ten minutes. Past that, new CONNECTs get 0x88, server unavailable. An outage never disconnects anyone, and Tether's health check doesn't look at Ledger or Chronicle, so a Ledger outage won't make your load balancer pull every node.

### What the audit trail holds

With audit on, Chronicle gets an event for each of these:

- a connect and a disconnect (`mqtt.connect`, `mqtt.disconnect`)
- a refused CONNECT, with the reason (`mqtt.auth.failed`)
- a PUBLISH or SUBSCRIBE the grants refused, with the topic (`mqtt.acl.denied`)
- a session taken over by another connection (`mqtt.session.takeover`)
- every change made through the REST admin API or the dashboard, with who made it (`admin.tenant.create`, `admin.device.revoke` and so on)

It never records a message or a delivery. You can narrow the list with `audit.events` (`connect`, `disconnect`, `auth_failure`, `acl_deny`, `takeover`, `admin`). A bad password is refused before Tether knows which tenant the client belongs to, so that event carries the username and no tenant. The same goes for any event whose tenant Tether can't look up, and for a tenant create that failed: they land in Chronicle's stream with no tenant, with the Tether tenant ID (empty when there's none) in the `tether_tenant` metadata.

The actor on an admin change is the subject your auth middleware put on the request, as a Forge auth context (Forge's auth extension and Authsome both do this). The binary's admin token records `admin-token`. With no auth context, the actor is empty.

The broker never waits on Chronicle. Events go on a queue of 10,000 and four writers take them off it. If a flood outruns Chronicle's database and the queue fills, new events are dropped and counted in `forge_tether_audit_dropped_total`. An event Chronicle itself refuses, or doesn't answer for, is lost too and counted in `forge_tether_audit_failures_total`. If you rely on the trail, watch both. Admin changes share that queue with the connection events, so a flood can push them out as well. A device hammering a topic it isn't allowed on doesn't fill the queue either: repeats of the same denial within a minute (`deny_window`) become one more event at the end of the window, with `suppressed` set to how many there were. Refused CONNECTs collapse the same way, by tenant, reason, remote host (the port doesn't count) and username, so a bot spraying passwords from one address costs you one event per username a minute plus the count. At shutdown the queue drains after the broker stops, so the last disconnects make it in.

Four metrics come with these parts, none with a tenant label: `forge_tether_metering_errors_total` (deltas Ledger didn't take and tenants the meter couldn't look up; a deleted tenant's leftover usage is dropped and logged once, not counted), `forge_tether_entitlement_checks_total{result}` with `allowed`, `denied` or `error`, `forge_tether_audit_dropped_total` and `forge_tether_audit_failures_total`.

## Per-tenant limits and secrets in Vault

A tenant's limits live on its record, and you set them with `PATCH /v1/tenants/:id`. When you want to change one tenant's limits without touching its plan, or keep a secret for one tenant (storage credentials, say), turn on `tenant_config` and keep them in [Vault](https://github.com/xraph/vault):

```yaml
extensions:
  tether:
    tenant_config:
      enabled: true
```

The binary runs Vault for you when `tether.tenant_config.enabled` is true, on its own database (SQLite or PostgreSQL), with Vault's REST routes off and its tables created at start. Vault's own `vault:` section in the same file still applies, so that's where `app_id` and `encryption_key_env` go. Without an encryption key Vault stores secrets unencrypted and logs a warning. Vault's dashboard pages only show up when the binary runs with `--insecure-admin`. They don't check who's calling and they work on the whole of Vault's app, so on a dashboard without auth they'd let anyone past the admin token.

In your own app, register Vault's extension (`github.com/xraph/vault/extension`), or Start fails with `ErrVaultRequired`. Mind you, Vault's extension doesn't create its own tables, so on a fresh SQL database build its store, call `Migrate` and pass it in with `WithStore`.

Then set an override with `PUT /tether/v1/tenants/:id/limits/override`:

```json
{"max_connections": 50, "max_session_expiry": "24h"}
```

A field you set wins over the stored one, zero included, so an override can lift a cap as well as lower it. A field you leave out keeps the stored value. `GET /v1/tenants/:id/limits` shows the stored limits, the override and what the broker enforces, and `DELETE .../limits/override` removes it. Live connections take the change at once, on every node of a cell.

The override is the tenant's own value of the `tether.limits` config entry in Vault, under the tenant's `external_id`, so you can edit it in Vault's dashboard too (in your own app, or the binary with `--insecure-admin`). The app-level value of that entry applies to every tenant without one of its own. A change made in Vault directly reaches new connections within 30 seconds and live ones at the next refresh (also 30 seconds). A value that doesn't parse is ignored and the last good one stays.

Vault is never read per message. The broker reads a tenant's overrides at CONNECT from a cache, and only the first CONNECT after a change waits on Vault, two seconds at most. If Vault is down, tenants keep the last value read, and a tenant Tether never read connects on its stored limits. Other parts of your app can read a tenant's config and secrets from the same cache, through `Extension.TenantConfig()`. Secrets are a tenant's own: there's no app-level fallback, so one tenant never sees another's.

## Configuration

The binary reads `--config <path>`, or `./tether.yaml` when that exists, and the defaults when it doesn't. A key you leave out keeps its default. [`tether.example.yaml`](tether.example.yaml) lists every key with a comment, and a test checks that it matches the defaults.

```yaml
server:
  http_address: ":8080"
  sqlite_path: "./data/tether.db"
  database:
    driver: sqlite
    dsn: ""

tether:
  base_path: "/tether"
  broker:
    tcp_address: ":1883"
    websocket_address: ""
    data_dir: "./data/sessions"
    max_session_expiry: 168h
    max_packet_size: 1048576
    max_topic_length: 1024
    max_inflight: 1024
```

| Key | Default | What it does |
| --- | --- | --- |
| `server.http_address` | `:8080` | Admin API, device publish endpoint and dashboard contract |
| `server.sqlite_path` | `./data/tether.db` | The SQLite file for tenants, devices, keys and roles. Used when the driver is `sqlite` |
| `server.database.driver` | `sqlite` | `sqlite` or `postgres` (`postgresql` works too). See [PostgreSQL for a cell across hosts](#postgresql-for-a-cell-across-hosts) |
| `server.database.dsn` | empty | The PostgreSQL connection string, needed with `postgres`. `TETHER_DATABASE_DSN` overrides it |
| `server.claim_store.dsn` | empty | Where the claim-check keeps large payloads: `s3://REGION/BUCKET`, `file:///path` or `local://./path`. Needed with the claim-check on. `TETHER_CLAIM_STORE_DSN` overrides it |
| `tether.base_path` | `/tether` | Prefix for every REST route |
| `tether.disable_routes` | `false` | Mounts no REST routes. The broker still runs |
| `tether.grove_database` | empty | Which grove database to use when the container holds more than one |
| `tether.disable_migrate` | `false` | Skips Tether's own table migration at startup, for when you run it some other way. Keysmith and warden still migrate theirs |
| `tether.dashboard_operators` | `false` | Makes every signed-in dashboard user an operator, with every tenant in reach |
| `tether.broker.tcp_address` | `:1883` | Plain MQTT. Empty turns it off |
| `tether.broker.tls` | off | MQTT over TLS: `address`, `cert_file` and `key_file`, and `client_auth` (`off`, or `request` to ask each client for a certificate) |
| `tether.broker.websocket_address` | off | MQTT over WebSocket, subprotocol `mqtt`, any path |
| `tether.broker.data_dir` | `./data/sessions` | Sessions, subscriptions, in-flight and retained messages. Empty keeps them in memory |
| `tether.broker.max_session_expiry` | `168h` | The longest session a client may ask for |
| `tether.broker.max_packet_size` | `1048576` | Largest MQTT packet, and the largest HTTP publish payload |
| `tether.broker.max_topic_length` | `1024` | A longer topic is refused with reason code 0x90 |
| `tether.broker.max_inflight` | `1024` | QoS 1 and 2 messages in flight per client, an offline session's queue included. Past it, messages for that client are dropped |
| `tether.broker.max_keep_alive` | off | The longest keep alive a 5.0 client may use. One that asks for more, or for none, is told this one as Server Keep Alive on its CONNACK. 3.1.1 clients keep their own |
| `tether.jwt` | off | Authsome JWT clients. See [Users and apps over JWT](#users-and-apps-over-jwt) |
| `tether.cluster` | off | Run the node in a cell. See [Run a cell](#run-a-cell) and the commented block in [`tether.example.yaml`](tether.example.yaml) |
| `tether.metering` | off | Send each tenant's usage to Ledger every `interval` (`60s`), under the keys in `features`. See [Billing and audit](#billing-and-audit) |
| `tether.entitlements` | off | Refuse and disconnect, with 0x97, a tenant whose plan lacks one of `features` (`[tether.access]`), and answer its HTTP publishes with 403. Also `interval` (`60s`), `check_timeout` (`2s`) and `fail_open` (`10m`) |
| `tether.audit` | off | Record the audit trail in Chronicle. Also `events` (every kind), `queue_size` (`10000`), `writers` (`4`) and `deny_window` (`1m`) |
| `tether.tenant_config` | off | Per-tenant limit overrides and secrets in Vault. Also `cache_ttl` (`30s`), `retry_after` (`5s`), `timeout` (`2s`) and `refresh_interval` (`30s`). The binary runs Vault on its database when it's on. See [Per-tenant limits and secrets in Vault](#per-tenant-limits-and-secrets-in-vault) |
| `tether.certs` | off | A CA per tenant that signs device client certificates. Also `encryption_key` (`TETHER_CA_KEY` overrides it), `ca_validity` (`87600h`), `default_validity` (`720h`) and `max_validity` (`8760h`). See [Can a device log in with a certificate?](#can-a-device-log-in-with-a-certificate) |
| `tether.claim_check` | off | Keep payloads over `threshold` (512 KiB) out of the cell. Also `encryption_key` (`TETHER_CLAIM_KEY` overrides it), `disable_encryption`, `disable_compression`, `bucket`, `fetch_timeout` (`5s`) and `sweep_interval` (`10m`). See [Large payloads](#large-payloads) |

Environment variables aren't a config source, with six exceptions. `TETHER_ADMIN_TOKEN` is read from the environment and never from the file, so the secret stays out of anything you commit. `TETHER_DATABASE_DSN` sets `server.database.dsn`, `TETHER_CLAIM_STORE_DSN` sets `server.claim_store.dsn`, `TETHER_CLAIM_KEY` sets `tether.claim_check.encryption_key` and `TETHER_CA_KEY` sets `tether.certs.encryption_key`, and each beats the file. `TETHER_NODE_ID` sets `tether.cluster.node_id`, and `--node-id` beats it. The `dashboard:` section of the same file belongs to the Forge dashboard.

In your own app the `tether:` block goes under `extensions.tether` (or a top-level `tether`) in the Forge config, and `WithConfig` and `WithBrokerConfig` layer over it.

## Status

Everything in [Why Tether?](#why-tether) works on one node and in a cell. What isn't there yet:

- Moving a tenant's sessions between cells. A moved tenant's clients start fresh sessions in their new cell.
- `max_sessions` across a cell. Connection and rate limits already cover the whole cell, but `max_sessions` still counts per node.
- Per-tenant caps on retained messages and subscriptions. A tenant can hold as many of either as its devices' grants allow, bounded only by the packet and topic limits.
- The dashboard pages for the cell and for cells. The contract already answers `nodes.list`, `rates.get`, `quotas.get`, `cells.list` and `cells.tenants`, and takes `tenants.place` and `tenants.release`, but forge-dashboard's Tether plugin doesn't draw them yet.
- Webhooks, outbound bridges and MQTT 5 re-authentication.
- Rotating a tenant's CA. A tenant gets one CA, and nothing replaces it yet. Device certificates renew from the same CA.

We ran the Eclipse Paho interoperability suite against one node and against a three-node cell on 2 November 2026. MQTT 3.1.1 passed 8 of 10 tests on both. MQTT 5.0 passed 19 of 27 on one node and 22 of 27 in the cell. The one Tether bug it found, a delayed will that went missing in a cell, was fixed the same day, though we haven't rerun the suite since. Every other failure comes from the test harness, the suite's own Python client, mochi, or one of two things Tether doesn't do: a server keep alive, and topic aliases, which stay off so a client can't name a topic the ACL never checked. [`interop/RESULTS.md`](interop/RESULTS.md) goes through them test by test, and [`interop/README.md`](interop/README.md) shows you how to run it yourself.

The chaos suite and the bench both run a cell on one machine. In the chaos suite a persistent session loses no acknowledged message when you `kill -9` a broker or a NATS server, or cut a node off from NATS. The design's target of a million connections on ten nodes needs several machines, though, and we haven't measured it yet.

## Documentation

There's no docs site for Tether yet. Every package with a public surface has an `llm.txt` that describes it in full, and they read fine for people too.

| If you want to | Read |
| --- | --- |
| Run the binary | [`cmd/tether/llm.txt`](cmd/tether/llm.txt), [`tether.example.yaml`](tether.example.yaml) |
| Call the admin API or the publish endpoint | [`api/llm.txt`](api/llm.txt) |
| Mount Tether in a Forge app | [`extension/llm.txt`](extension/llm.txt), [`extension/contract/llm.txt`](extension/contract/llm.txt) |
| Understand the broker's hooks and limits | [`broker/llm.txt`](broker/llm.txt), [`limits/llm.txt`](limits/llm.txt) |
| Run nodes as a cell | [`cluster/llm.txt`](cluster/llm.txt), [`extension/llm.txt`](extension/llm.txt) |
| Meter usage, check entitlements or audit | [`metering/llm.txt`](metering/llm.txt), [`audit/llm.txt`](audit/llm.txt), [`extension/llm.txt`](extension/llm.txt) |
| Plug in device keys, JWTs or client certificates | [`auth/llm.txt`](auth/llm.txt), [`pki/llm.txt`](pki/llm.txt), [`events/llm.txt`](events/llm.txt) |
| Write topic grants | [`perm/llm.txt`](perm/llm.txt), [`acl/llm.txt`](acl/llm.txt), [`topic/llm.txt`](topic/llm.txt) |

## FAQ

### How do I keep MQTT tenants apart on one broker?

Create a tenant per customer and give each device a key under its tenant. Tether resolves the tenant when the client connects and namespaces its client ID and topics on the server, so a client can't reach another tenant's topics even with a `#` filter. Each tenant also gets its own `$SYS` tree, and mochi's global `$SYS/broker/...` is hidden from every client.

### What happens to a connected device when I revoke its key?

It's disconnected within moments, without waiting for it to reconnect. The same goes for deleting the device or disabling its tenant. If the device was pinned to a client ID, its session is deleted too. Revoking or deleting a device revokes its client certificates as well.

### Can a device log in with a certificate?

Yes, once you turn on `tether.certs` and set `tether.broker.tls.client_auth: request`. Each tenant gets its own CA (`POST /tether/v1/tenants/:id/ca`), and a device sends a CSR it signed with its own key to `POST /tether/v1/tenants/:id/devices/:deviceId/certificates`, so the private key never leaves it. The certificate names the tenant and the device, and when the device presents it in the TLS handshake Tether checks it against that tenant's CA and the record of what it issued, with no password at all. The device keeps the grants of its key's roles. Revoking a certificate disconnects the device on every node at once, and `require_cert` (or `PUT .../devices/:deviceId/auth`) makes Tether refuse the device's key from then on. The admin routes are in [`api/llm.txt`](api/llm.txt).

### Does Tether support MQTT 5?

Yes. Clients can speak MQTT 3.1.1 or 5, over TCP, TLS or WebSocket. Topic aliases are the one feature turned off, so a client can't name a topic the ACL check never saw.

### Can I use Tether without Forge?

You can run the binary without writing any Forge code, since it's a Forge app built for you. To embed Tether in your own service, the extension is the supported path, and that needs Forge. The `broker` package also works on its own: `broker.New` takes any `auth.Authenticator` and `broker.PermLoader`, so you can start a broker on your own credentials and grants. You give up the REST API and the dashboard, and you call the broker's admin methods yourself when a key or a role changes.

### Does Tether cluster?

Yes. Nodes form a cell over NATS JetStream, either with NATS embedded in each node (up to three) or with a NATS cluster you run. A client can connect to any node of the cell. See [Run a cell](#run-a-cell).

### Where are device passwords stored?

Nowhere in plain text. Keysmith stores a hash of each key, and the raw key appears once, in the reply that creates or rotates the device. Admin routes never return it again.

## Contributing

Issues and focused pull requests are welcome on [GitHub](https://github.com/muonoai/tether/issues). Run Go commands with `GOWORK=off` if a parent directory has a `go.work`:

```bash
GOWORK=off go test -race -count=1 ./...
golangci-lint run ./...
make check                                   # fmt, vet and lint
```

The PostgreSQL store tests skip unless `TETHER_TEST_POSTGRES` holds a DSN for a server where the role may create databases. [AGENTS.md](AGENTS.md) has the details, the lint rules and how to run those tests against a throwaway container. Commits follow [Conventional Commits](https://www.conventionalcommits.org/).

## License

MIT. See [LICENSE](LICENSE).

Tether is part of the [forgery stack](https://github.com/xraph/forge#the-forgery-stack) built on [Forge](https://github.com/xraph/forge), by [Rex Raphael](https://github.com/juicycleff) and [contributors](https://github.com/muonoai/tether/graphs/contributors).
