# Paho interoperability results

Second run of the Eclipse Paho interoperability suite against Tether, on 6 December 2026. The first run was on 2 November 2026, before the delayed will fix, and the comparison with it is below. How to rerun it is in [README.md](README.md).

| | |
|---|---|
| Suite | `eclipse/paho.mqtt.testing` at `fdab9d2b1ce125385135e5d9f282a0ad315268cc` (31 October 2026), same as the first run |
| Tether | `24d0513889772f1bd494a0945ad9100463a4df38` (main) |
| Protocol library | mochi-mqtt v2.7.9 |
| Machine | MacBook Pro, Apple M5 Max, 18 cores, 128 GiB, macOS 27.2.1 |
| Toolchain | Go 1.27.4, Python 3.15.2 |
| Auth and grants | any client into one tenant, `#` for publish and subscribe |

Main gained two merges while we wrote this up (`2cb1fa4`, which logs mochi's per-connection warning at debug, and `fe58131`, which caches warden role loads). Neither touches a path the suite exercises: the harness has its own permission loader, so the role cache never runs. The numbers below hold for `c5ab8ae` too.

## Totals

| Run | Pass | Fail | First run |
|---|---|---|---|
| MQTT 3.1.1, single node | 8 of 10 | 2 | 8 of 10 |
| MQTT 3.1.1, three-node cell | 8 of 10 | 2 | 8 of 10 |
| MQTT 3.1.1, cell, spread | 8 of 10 | 2 | 8 of 10 |
| MQTT 5.0, single node | 19 of 27 | 8 | 19 of 27 |
| MQTT 5.0, three-node cell | 24 of 27 | 3 | 22 of 27 |
| MQTT 5.0, cell, spread | 23 of 27 | 4 | 21 of 27 |

"Spread" means `run.sh ... spread`: the suite's connections go round-robin across the three nodes, so its two clients sit on different nodes. In the plain cell runs both clients connect to n1 and only the cell machinery behind it is shared.

We ran `run.sh` twice, once plain and once with `spread`, so every single-node number above comes from two runs that agreed test for test. In the plain run both cell runs died before the first test: n1's embedded NATS server never reported ready (more under "Other things we saw"). We reran those two by hand with the same binary, flags and runner, and that is what the cell rows show.

The cell is where the change is. `test_will_delay` and `test_will_message` now pass in the cell and in spread, which is the delayed will fix (`f073d7e`) doing its job. Nothing that passed in the first run fails now.

Nine distinct tests still fail somewhere. None of them is a Tether bug in the sense the lost delayed will was: each one is the harness, the suite's own Python client, a choice Tether made on purpose, or mochi. Two of them do point at things on the wire worth fixing in Tether, and the last section lists those.

## MQTT 3.1.1 (`client_test.py`)

| Test | Single | Cell | Spread | Change |
|---|---|---|---|---|
| testBasic | ok | ok | ok | |
| test_dollar_topics | FAIL | FAIL | FAIL | |
| test_keepalive | ok | ok | ok | |
| test_offline_message_queueing | ok | ok | ok | |
| test_overlapping_subscriptions | ok | ok | ok | |
| test_redelivery_on_reconnect | ok | ok | ok | |
| test_retained_messages | ok | ok | ok | |
| test_subscribe_failure | FAIL | FAIL | FAIL | |
| test_unsubscribe | ok | ok | ok | |
| test_zero_length_clientid | ok | ok | ok | |

## MQTT 5.0 (`client_test5.py`)

| Test | Single | Cell | Spread | Change |
|---|---|---|---|---|
| test_assigned_clientid | ok | ok | ok | |
| test_basic | ok | ok | ok | |
| test_client_topic_alias | ok | ok | ok | |
| test_dollar_topics | FAIL | ok | ok | |
| test_flow_control1 | ok | ok | ok | |
| test_flow_control2 | ERROR | ok | ERROR | |
| test_keepalive | ok | ok | ok | |
| test_maximum_packet_size | ok | ok | ok | |
| test_offline_message_queueing | ok | ok | ok | |
| test_overlapping_subscriptions | ok | ok | ok | |
| test_payload_format | ok | ok | ok | |
| test_publication_expiry | ok | ok | ok | |
| test_redelivery_on_reconnect | ok | ok | ok | |
| test_request_response | ok | ok | ok | |
| test_retained_message | FAIL | ok | ok | |
| test_server_keep_alive | FAIL | FAIL | FAIL | |
| test_server_topic_alias | FAIL | FAIL | FAIL | |
| test_session_expiry | ok | ok | ok | |
| test_shared_subscriptions | ok | ok | ok | |
| test_subscribe_failure | FAIL | FAIL | FAIL | |
| test_subscribe_identifiers | FAIL | ok | ok | |
| test_subscribe_options | ok | ok | ok | |
| test_unsubscribe | ok | ok | ok | |
| test_user_properties | TIMEOUT | ok | ok | |
| test_will_delay | ok | ok | ok | cell and spread fixed (were TIMEOUT) |
| test_will_message | ok | ok | ok | cell and spread fixed (were FAIL) |
| test_zero_length_clientid | ok | ok | ok | |

A TIMEOUT means the test hung until our 120 second per-test alarm fired. The suite has no timeout of its own.

## Every failure, sorted

Line numbers are for `24d0513`. mochi paths are in `github.com/mochi-mqtt/server/v2@v2.7.9`, and suite paths are relative to its `interoperability/` directory.

| Test | Where | What the test wants | What Tether did | Verdict | Where it's decided |
|---|---|---|---|---|---|
| test_subscribe_failure (3.1.1, 5.0) | every run | SUBACK 0x80 for `test/nosubscribe` | granted QoS 2 | harness | `interop/main.go:77` grants `#`, which covers the topic. Grants only allow, and the suite's cleanup subscribes to `#` (`client_test5.py:72`), so no grant set both lets cleanup run and refuses this one. |
| test_dollar_topics (3.1.1) | every run | a QoS 1 publish to `$TopicA/B` that nobody's `+/+` sees | ACL denied the publish and the server sent DISCONNECT (`e000`), which a 3.1.1 client doesn't expect | harness (the wire behaviour is gap 2) | `topic/topic.go:145`: a `#` grant never covers a `$` topic. The DISCONNECT comes from `server.go:873` on a single node and from `broker/hook.go:923` through `broker/broker.go:556` in a cell. |
| test_dollar_topics (5.0) | single | same, 5.0 | PUBACK 0x87 with reason string "not authorized", 21 bytes | harness, then the suite's client | `topic/topic.go:145` again. The ack comes from `server.go:1138`. The suite's client asserts a PUBACK is 2 to 4 bytes (`mqtt/formats/MQTTV5/MQTTV5.py:1108`), which the spec doesn't require. The cell's PUBACK is 5 bytes (`broker/clusterlog.go:1155`) and passes. |
| test_server_keep_alive (5.0) | every run | CONNACK with Server Keep Alive 60 | CONNACK with Receive Maximum 1024 and no Server Keep Alive | suite configuration | The 60 is the suite's own reference broker setting. Server Keep Alive is optional, and Tether has no setting for it: nothing in `broker/` sets it. |
| test_server_topic_alias (5.0) | every run | the broker assigns a topic alias on delivery | no alias | deliberate | Off in both directions by design (design doc, protocol table). `caps.TopicAliasMaximum = 0` at `broker/broker.go:240` and `cl.Properties.Props.TopicAliasMaximum = 0` at `broker/hook.go:513`. |
| test_retained_message (5.0) | single | a clean QoS 1 exchange | PUBACK `40 12 0003 01 0e 26...` (18 bytes): reason 0x01 plus the publisher's two user properties copied on | mochi (Tether can switch it off: gap 1) | `server.go:942` builds the ack from the publish's properties with `QosCodes[1]`. Tether leaves `Compatibilities.NoInheritedPropertiesOnAck` off (`broker/broker.go:239` to `:251`). The client's receive thread dies on the length assert and the test fails on a leftover outbound message. |
| test_user_properties (5.0) | single | three messages back with user properties | same 18-byte PUBACK, then a PUBREC `50 12 0004 00 0e 26...` | mochi (gap 1) | Same as above. The client's receive thread is dead, so it waits for messages forever. |
| test_subscribe_identifiers (5.0) | single | one message | three, two of them retained leftovers | cascade | `test_retained_message` fails before its `cleanRetained()` call. Passes on its own and in the cell. |
| test_flow_control2 (5.0) | single, spread (ok in the cell) | DISCONNECT 0x93 after the receive maximum is exceeded | sent DISCONNECT 0x93 "receive maximum exceeded" after 1024 unacknowledged QoS 2 publishes and closed | the test | Single node: `server.go:864`. Cell: `broker/clusterlog.go:576` (logged as `tether: receive maximum exceeded outstanding=1024 limit=1024`). The client answers each PUBREC with a PUBREL and hits `BrokenPipeError` writing to the closed socket before it reads the DISCONNECT (`client_test5.py:1023`). |

## What changed since the first run

Newly passing: `test_will_delay` and `test_will_message`, in the cell and in spread. The first run lost a delayed will whenever the will delay was at least the session expiry, because the session key's TTL and the will timer were due at the same moment and the key usually won. `f073d7e` keeps a key that holds a delayed will alive until the will is due plus twice the dead-node timeout, so `tryFire` (`broker/clusterlive.go:1042`) finds it. `test_will_message` failed before only because it ran right after the 120 second hang, as we guessed then. With the hang gone it passes.

Newly failing: nothing.

Same as before: every other result, test for test, including `test_flow_control2` passing in the cell and failing in spread. Its race is in the client, so which way it goes depends on timing more than on the node.

Not seen again: the 21 second QoS 1 and 2 delivery stall from the first run's cell. Both 5.0 cell runs took 152 seconds from start to finish, while the single-node runs took 275 seconds, 120 of them spent in the `test_user_properties` timeout. So the cell runs were no slower than a single node, and a 21 second stall would have shown. We still can't say it's gone, only that it didn't happen.

## Real gaps

None of these is a broker fix in this commit. Each one could be its own task.

### 1. A single node echoes the publisher's user properties onto its PUBACK

A 5.0 QoS 1 or 2 publish that carries user properties gets them back on its PUBACK or PUBREC, and the PUBACK also carries reason code 0x01, which isn't a valid PUBACK reason. That costs three single-node 5.0 tests (`test_retained_message`, `test_user_properties`, and `test_subscribe_identifiers` behind it). It's mochi's default, but mochi has a switch for it and Tether doesn't flip it, and the cell already sends a plain success, so the two modes disagree on the wire.

The fix is one line in `Broker.Start` (`broker/broker.go:239`): `caps.Compatibilities.NoInheritedPropertiesOnAck = true`. With no properties left on a success ack, mochi's encoder writes no reason byte for codes below 0x80 (`packets/packets.go:712`), so the bogus 0x01 goes too and the PUBACK becomes `40 02 <id>`. Refusals keep their reason string, since `buildAck` adds it after clearing the properties (`server.go:1141`). Add a raw-packet test in `broker/` that publishes QoS 1 and QoS 2 with a user property and checks the ack is exactly 4 bytes. We'd expect single-node 5.0 to go from 19 to 22 of 27.

### 2. A 3.1.1 client gets a DISCONNECT when its publish is refused

MQTT 3.1.1 only lets a client send DISCONNECT. When the ACL refuses a 3.1.1 client's QoS 1 or 2 publish, the connection has to close (3.1.1 has no negative PUBACK), but Tether writes a DISCONNECT first, on both a single node (mochi's `processPublish`, `server.go:873`) and in a cell (Tether's own `disconnect` call at `broker/hook.go:923`, which goes through `srv.DisconnectClient` at `broker/broker.go:556`). Strict 3.1.1 clients, the suite's included, treat it as a protocol error.

In the cell branch, close a client below protocol 5 with `cl.Stop(packets.ErrNotAuthorized)` and skip the write. On a single node, mochi decides it before Tether sees the packet, so make the single-node path work the way the cell already does: `OnACLCheck` lets writes through (`broker/hook.go:1296` does that today only with a cluster), and `OnPublish` refuses, writing the 0x87 ack itself for 5.0 and closing silently for 3.1.1. While you're there, check the other `disconnect` callers (`broker/admin.go:417` on a revoked key, for one) for 3.1.1 clients as well. The suite's test would still fail with a `#` grant, because the publish is refused, but the client would see a plain close.

### Not gaps, but worth a decision

Server Keep Alive. Tether can't cap a client's keep alive, so a device that asks for 65535 seconds can hold its client ID on a dead connection for about 27 hours, one and a half times the keep alive, before the broker notices. A `MaxKeepAlive` option that lowers it and sets Server Keep Alive on the CONNACK (mochi lets a hook do this per client in `OnConnect`) would also pass `test_server_keep_alive` if the harness set it to 60. The design doesn't ask for it.

Message expiry. Every delivered message carries a Message Expiry Interval of 86400, on a single node and in the cell, even when the publisher set none (the suite prints it in the `test_server_topic_alias` failure). That's mochi's `MaximumMessageExpiryInterval` default (`server.go:70`, applied on write in `clients.go:535`). MQTT 5 says a message without one doesn't expire, so a message queued for an offline device now drops after a day. That may well be what you want for a fleet, but it should be a choice written down somewhere.

## Not Tether bugs, in more detail

### Harness and suite configuration

`test_subscribe_failure` wants a SUBSCRIBE to `test/nosubscribe` refused, and the broker answered with granted QoS 2 (`9003000202` on 3.1.1). The harness grants `#`, which covers it. Tether's grants only allow, and the suite's cleanup needs `#`, so no grant set gets both. Skipping this test is the honest option for this harness.

`test_dollar_topics` publishes QoS 1 to `$TopicA/B`. A `#` grant never covers a `$` topic, so the ACL denies it. The suite's own comment on the test says a server may refuse `$` publishes and the test should then be left out. With `-grant '#,$TopicA/#'` it passes on 3.1.1 and on 5.0, single node, which we checked again on this run. On 5.0 in the cell it passes anyway, because the cell's 0x87 PUBACK has no reason string and fits the suite client's 4-byte limit.

`test_server_keep_alive` expects the CONNACK to carry Server Keep Alive 60, the suite's reference broker setting. Tether's CONNACK is `2006000003210400`: Receive Maximum 1024 and nothing else.

### Deliberate

`test_server_topic_alias` wants the broker to assign an alias on delivery. Topic aliases are off in both directions by design, so the CONNACK leaves Topic Alias Maximum at its default of 0 and every delivery carries the full topic. `test_client_topic_alias` passes; it checks that the broker refuses alias 0.

### The suite's Python client

`test_retained_message` and `test_user_properties`, single node only, are gap 1 seen from the client: it rejects an 18-byte PUBACK and its receive thread dies. In the cell the PUBACK is `40 02 0003` and both pass. From a capture of the two tests against a single node on this run:

```
S>C PUBACK  len=18 40120003010e2600016100013226000163000133
S>C PUBREC  len=18 50120004000e2600016100013226000163000133
S>C PUBACK  len=21 4015000387111f000e6e6f7420617574686f72697a6564   (test_dollar_topics)
```

`test_flow_control2` is a race in the test. The broker sends DISCONNECT 0x93 and closes, the client is still writing PUBRELs, and it gets `BrokenPipeError` before it reads the DISCONNECT. It passed in both plain cell runs we've made and failed everywhere else.

### Cascades

`test_subscribe_identifiers`, single node. `test_retained_message` fails before its `cleanRetained()`, so three retained messages are still there when this test subscribes, and it counts 3 where it expects 1. It passes on its own and in the cell.

## Fixed since the first run

### A delayed will was lost in a cell when the will delay was at least the session expiry

Test: `test_will_delay` (5.0), third phase, cell and spread. The client connects with Session Expiry Interval 2 and Will Delay Interval 5 and drops its socket. MQTT 5 says the will goes out when the delay ends or the session ends, whichever comes first, so it should arrive after about 2 seconds. In the first run it never arrived in a cell. `probe_will_delay.py` showed it went missing every time the delay was at least the expiry, and sometimes when they were equal.

`clusterWill` clamped the delay to the session expiry, so the will was due at the same moment the session key's TTL ran out. When the timer fired, `tryFire` read the key, found `tether.ErrNotFound`, took that as "the session came back and cancelled the will", and dropped it. `f073d7e` (2 November 2026) keeps a key that holds a delayed will until the will is due plus twice the time it takes to declare a silent node dead. `TestDelayedWillAtSessionExpiry` and `TestDeadNodeDelayedWillAtSessionExpiry` in `broker/clusterlive_test.go` cover it, and this run confirms it from the outside: the test passes in the cell and in spread.

## Other things we saw

The plain `run.sh` cell runs both failed to start. n1 logged `connect: cluster: tether/cluster: nats or jetstream unavailable: embedded server not ready for connections` after its 60 second wait, while n2 and n3 connected, twice in a row two minutes apart. Seven minutes later the spread run's cell started fine, and so did the two hand reruns and five more starts we tried on purpose, each in 3 to 4 seconds. The harness runs NATS with `NoLog` (`cluster/embedded.go:41`), so the log can't say why. Our guess is that something else on the machine held 127.0.0.1:14222 or 14322 for a while: other sessions were running tests on it. If it happens to you, rerun, or pass `-nats-port` to the harness. A harness that turned NATS logging on when startup fails would make this a lot easier to pin down.

mochi logs `client keepalive is below minimum recommended value` for every suite connection with keep alive 0 or 5, at WARN. It's noise from the suite's settings. The only other WARNs are `nats disconnected` lines at shutdown.

3.1.1 `test_offline_message_queueing` prints that the server doesn't queue QoS 0 messages for offline clients, and `test_overlapping_subscriptions` prints that it sends one message for all overlapping subscriptions. Both are informational and both tests pass.

The mochi-global `$SYS` and per-tenant namespacing failures that the design notes predicted still haven't shown up: the suite doesn't test either.
