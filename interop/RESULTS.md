# Paho interoperability results

Third run of the Eclipse Paho interoperability suite against Tether, on 6 December 2026, a few hours after the second. The second run found two things on the wire that Tether got wrong, and this run checks the fixes for both. The first run was on 2 November 2026, before the delayed will fix. How to rerun it is in [README.md](README.md).

| | |
|---|---|
| Suite | `eclipse/paho.mqtt.testing` at `fdab9d2b1ce125385135e5d9f282a0ad315268cc` (31 October 2026), same as both earlier runs |
| Tether | `09728ceefc63d5c36bec199a1e296a61918a96bb`: main at `2307e5c`, plus the second run's write-up and the two fixes (`cb4a181`, `09728ce`) |
| Protocol library | mochi-mqtt v2.7.9 |
| Machine | MacBook Pro, Apple M5 Max, 18 cores, 128 GiB, macOS 27.2.1 |
| Toolchain | Go 1.27.4, Python 3.15.2 |
| Auth and grants | any client into one tenant, `#` for publish and subscribe |

## Totals

| Run | Pass | Fail | Second run | First run |
|---|---|---|---|---|
| MQTT 3.1.1, single node | 8 of 10 | 2 | 8 of 10 | 8 of 10 |
| MQTT 3.1.1, three-node cell | 8 of 10 | 2 | 8 of 10 | 8 of 10 |
| MQTT 3.1.1, cell, spread | 8 of 10 | 2 | 8 of 10 | 8 of 10 |
| MQTT 5.0, single node | 23 of 27 | 4 | 19 of 27 | 19 of 27 |
| MQTT 5.0, three-node cell | 23 of 27 | 4 | 24 of 27 | 22 of 27 |
| MQTT 5.0, cell, spread | 22 of 27 | 5 | 23 of 27 | 21 of 27 |

"Spread" means `run.sh ... spread`: the suite's connections go round-robin across the three nodes, so its two clients sit on different nodes. In the plain cell runs both clients connect to n1 and only the cell machinery behind it is shared.

We ran `run.sh` twice, once plain and once with `spread`, so the single-node rows come from two runs that agreed test for test. Both cell runs started cleanly this time.

The single node is where the change is. Four 5.0 tests that failed there now pass. Three of them (`test_retained_message`, `test_user_properties` and `test_subscribe_identifiers` behind them) are the PUBACK fix. The fourth, `test_dollar_topics`, passes because a refused publish now gets the cell's five-byte PUBACK 0x87 on a single node too, and the suite's client takes that. The single node and the cell now put the same acks on the wire. We also ran the single node three times with only the first fix (`cb4a181`), on a quiet machine: 22 of 27 every time, the same five failures, with `test_dollar_topics` among them. So the PUBACK fix is worth three tests and the refusal fix one.

The cell and spread rows each lost a test, and neither loss is Tether. `test_flow_control2` failed in the plain cell, where it passed last time. It's the race in the suite's client that the second run wrote up, and it goes both ways: on its own in a cell it passed 1 of 3 on this build and 2 of 3 on main. `test_request_response` failed in spread. The packet capture shows the suite publishing the request in the same millisecond it subscribed the responder, before the responder's SUBACK, which it never waits for (more below). It passed 5 of 5 on its own in spread, on this build and on main.

3.1.1 scores the same, but its `test_dollar_topics` failure looks different now: the refused publish closes the connection without the DISCONNECT that 3.1.1 doesn't allow. With `-grant '#,$TopicA/#'` it passes on a single node and in the cell, and so does the 5.0 one.

## MQTT 3.1.1 (`client_test.py`)

| Test | Single | Cell | Spread | Change |
|---|---|---|---|---|
| testBasic | ok | ok | ok | |
| test_dollar_topics | FAIL | FAIL | FAIL | now a plain close, no DISCONNECT |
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
| test_dollar_topics | ok | ok | ok | single fixed (was FAIL) |
| test_flow_control1 | ok | ok | ok | |
| test_flow_control2 | ERROR | ERROR | ERROR | cell ERROR (was ok), the client's race |
| test_keepalive | ok | ok | ok | |
| test_maximum_packet_size | ok | ok | ok | |
| test_offline_message_queueing | ok | ok | ok | |
| test_overlapping_subscriptions | ok | ok | ok | |
| test_payload_format | ok | ok | ok | |
| test_publication_expiry | ok | ok | ok | |
| test_redelivery_on_reconnect | ok | ok | ok | |
| test_request_response | ok | ok | FAIL | spread FAIL (was ok), the suite's race |
| test_retained_message | ok | ok | ok | single fixed (was FAIL) |
| test_server_keep_alive | FAIL | FAIL | FAIL | |
| test_server_topic_alias | FAIL | FAIL | FAIL | |
| test_session_expiry | ok | ok | ok | |
| test_shared_subscriptions | ok | ok | ok | |
| test_subscribe_failure | FAIL | FAIL | FAIL | |
| test_subscribe_identifiers | ok | ok | ok | single fixed (was FAIL) |
| test_subscribe_options | ok | ok | ok | |
| test_unsubscribe | ok | ok | ok | |
| test_user_properties | ok | ok | ok | single fixed (was TIMEOUT) |
| test_will_delay | ok | ok | ok | |
| test_will_message | ok | ok | ok | |
| test_zero_length_clientid | ok | ok | ok | |

A TIMEOUT means the test hung until our 120 second per-test alarm fired. The suite has no timeout of its own. Nothing timed out this time.

## Every failure, sorted

Line numbers are for `09728ce`. mochi paths are in `github.com/mochi-mqtt/server/v2@v2.7.9`, and suite paths are relative to its `interoperability/` directory.

| Test | Where | What the test wants | What Tether did | Verdict | Where it's decided |
|---|---|---|---|---|---|
| test_subscribe_failure (3.1.1, 5.0) | every run | SUBACK 0x80 for `test/nosubscribe` | granted QoS 2 | harness | `interop/main.go:77` grants `#`, which covers the topic. Grants only allow, and the suite's cleanup subscribes to `#` (`client_test5.py:72`), so no grant set both lets cleanup run and refuses this one. |
| test_dollar_topics (3.1.1) | every run | a QoS 1 publish to `$TopicA/B` that nobody's `+/+` sees | ACL refused the publish and closed the connection without a byte. The client then finds the publish still unacknowledged when it disconnects (`mqtt/clients/V311/main.py:193`). | harness | `topic/topic.go:145`: a `#` grant never covers a `$` topic. The refusal is `broker/hook.go:919`, and the close is `disconnect` (`broker/broker.go:563`). Passes with `-grant '#,$TopicA/#'`. |
| test_server_keep_alive (5.0) | every run | CONNACK with Server Keep Alive 60 | CONNACK with Receive Maximum 1024 and no Server Keep Alive | suite configuration | The 60 is the suite's own reference broker setting. Server Keep Alive is optional, and Tether has no setting for it: nothing in `broker/` sets it. |
| test_server_topic_alias (5.0) | every run | the broker assigns a topic alias on delivery | no alias | deliberate | Off in both directions by design (design doc, protocol table). `caps.TopicAliasMaximum = 0` at `broker/broker.go:240` and `cl.Properties.Props.TopicAliasMaximum = 0` at `broker/hook.go:513`. |
| test_flow_control2 (5.0) | every run this time (passes about half the time in a cell) | DISCONNECT 0x93 after the receive maximum is exceeded | sent DISCONNECT 0x93 "receive maximum exceeded" after 1024 unacknowledged QoS 2 publishes and closed | the test | Single node: mochi's `server.go:864`. Cell: `broker/clusterlog.go:576` (logged as `tether: receive maximum exceeded outstanding=1024 limit=1024`). The client answers each PUBREC with a PUBREL and hits `BrokenPipeError` writing to the closed socket before it reads the DISCONNECT (`client_test5.py:1023`). |
| test_request_response (5.0) | spread, once | the responder gets the request | the request was published before the responder's subscription reached the cell, so the responder never got it | the test | The test waits on `callback.subscribeds` after subscribing the responder (`client_test5.py:682`), which already holds the requester's SUBACK, so it doesn't wait at all. The capture has the responder's SUBSCRIBE and the requester's PUBLISH in the same millisecond and the SUBACK after both. |

## What changed since the second run

Newly passing: `test_dollar_topics`, `test_retained_message`, `test_subscribe_identifiers` and `test_user_properties`, all 5.0 on a single node. The first three were the PUBACK echoing the publisher's user properties, and the fourth was the refused publish's PUBACK carrying a reason string the suite's client wouldn't read. Both are fixed below.

Newly failing: `test_flow_control2` in the plain cell and `test_request_response` in spread. Both are races in the suite, as the table above says. Neither path changed in this run's fixes, and both pass and fail on main as well.

The single-node 5.0 run took about 150 seconds, against 275 last time. The 120 second hang in `test_user_properties` is gone.

## Fixed in this run

### 1. A single node echoed the publisher's user properties onto its PUBACK

Commit `cb4a181`. mochi builds every PUBACK, PUBREC, PUBREL and PUBCOMP from the properties of the packet it answers (`buildAck`, `server.go:1137`). A 5.0 publish with user properties got them back on its PUBACK or PUBREC, and a QoS 1 PUBACK also carried reason code 0x01, which isn't a PUBACK reason. The suite's client refuses an ack longer than 4 bytes (`mqtt/formats/MQTTV5/MQTTV5.py:1108`), its receive thread died, and three single-node tests went with it. The cell writes its own PUBACK and PUBREC, so it passed those tests, but writing the test turned up one more echo: mochi's PUBCOMP in a cell copied a PUBREL's user properties too.

`Broker.Start` now sets `Compatibilities.NoInheritedPropertiesOnAck` (`broker/broker.go:251`). `buildAck` then starts from empty properties, and mochi's encoder writes no reason byte for a success with no properties (`packets/packets.go:712`), so a success is `40 02 <id>` on a single node and in a cell alike. The flag does nothing else in mochi. `TestAckCarriesNoPublishProperties` (`broker/wire_test.go`) checks the PUBACK, the PUBREC and the PUBCOMP byte for byte, on a single node and in a one-node cell.

### 2. A 3.1.1 client got a DISCONNECT when its publish was refused

Commit `09728ce`. MQTT 3.1.1 only lets a client send DISCONNECT, and it has no failure ack. When a server refuses a publish it must either ack it as normal or close the connection (MQTT-3.3.5-2). The design rules out the ack: a PUBACK says the message is on durable storage, and a refused one isn't. So the connection closes, without the DISCONNECT that both modes used to write first.

`disconnect` (`broker/broker.go:562`) now stops a client below 5.0 without writing anything. That covers every disconnect Tether makes, not just the refused publish: an admin kick, a revoked key, a lost session, a fenced node. On a single node mochi decided the refusal itself and wrote the DISCONNECT before Tether saw the packet, so the publish ACL moved from `OnACLCheck` to `OnPublish` (`broker/hook.go:919`), the way the cell already did it. A refused 5.0 publish there now gets the cell's five bytes, PUBACK or PUBREC 0x87 with no reason string, where mochi used to add "not authorized". Every refusal is still counted and audited. `TestRefusedPublish311ClosesSilently` and `TestRefusedPublishAck5` cover both modes.

The broker logs show it too. A refused 3.1.1 publish used to log two `not authorized` WARNs from mochi, and now it logs nothing above Debug.

## Fixed after the run

A 3.1.1 client whose session was taken over got DISCONNECT 0x8E, on a single node and in a cell. That one was mochi's: `inheritClientSession` (`server.go:564`) calls `DisconnectClient` on the old connection whatever its version, before any Tether hook runs. The suite doesn't test a takeover, so it never showed up in the scores, and this run's numbers stand. A same-node takeover in a cell went through the same mochi code, and the new test failed there too before the fix.

`OnPacketEncode` now turns any DISCONNECT bound for a 3.1.1 client into a packet type mochi can't encode (`unsendable`, `broker/hook.go`), so the write fails and nothing reaches the wire. `DisconnectClient` stops the client straight after with the code it was given, so the connection still closes and the audit still records 0x8E. That also covers mochi's other two DISCONNECTs, a publish over the receive maximum and a listener closing. `TestTakeoverDisconnect` (`broker/wire_test.go`) checks both modes: the old 3.1.1 connection closes without a byte, a 5.0 one still gets DISCONNECT 0x8E, and both takeovers are audited.

### Not gaps, but worth a decision

Server Keep Alive. Tether can't cap a client's keep alive, so a device that asks for 65535 seconds can hold its client ID on a dead connection for about 27 hours, one and a half times the keep alive, before the broker notices. A `MaxKeepAlive` option that lowers it and sets Server Keep Alive on the CONNACK (mochi lets a hook do this per client in `OnConnect`) would also pass `test_server_keep_alive` if the harness set it to 60. The design doesn't ask for it.

Message expiry. Every delivered message carries a Message Expiry Interval of 86400, on a single node and in the cell, even when the publisher set none (the suite prints it in the `test_server_topic_alias` failure). That's mochi's `MaximumMessageExpiryInterval` default (`server.go:70`, applied on write in `clients.go:535`). MQTT 5 says a message without one doesn't expire, so a message queued for an offline device now drops after a day. That may well be what you want for a fleet, but it should be a choice written down somewhere.

## Not Tether bugs, in more detail

### Harness and suite configuration

`test_subscribe_failure` wants a SUBSCRIBE to `test/nosubscribe` refused, and the broker answered with granted QoS 2 (`9003000202` on 3.1.1). The harness grants `#`, which covers it. Tether's grants only allow, and the suite's cleanup needs `#`, so no grant set gets both. Skipping this test is the honest option for this harness.

`test_dollar_topics` publishes QoS 1 to `$TopicA/B`. A `#` grant never covers a `$` topic, so the ACL refuses it. The suite's own comment on the test says a server may refuse `$` publishes and the test should then be left out. On 5.0 the refusal is a PUBACK 0x87 and the test passes anyway, since all it checks is that nobody received the message. On 3.1.1 the connection closes, and the client then trips over its own unacknowledged publish when the test disconnects. With `-grant '#,$TopicA/#'` both pass, on a single node and in the cell; we checked that again on this run.

`test_server_keep_alive` expects the CONNACK to carry Server Keep Alive 60, the suite's reference broker setting. Tether's CONNACK is `200b0000082104002700100000`: Receive Maximum 1024, Maximum Packet Size 1 MiB, and no Server Keep Alive.

### Deliberate

`test_server_topic_alias` wants the broker to assign an alias on delivery. Topic aliases are off in both directions by design, so the CONNACK leaves Topic Alias Maximum at its default of 0 and every delivery carries the full topic. `test_client_topic_alias` passes; it checks that the broker refuses alias 0.

### The suite's own races

`test_flow_control2` races the broker. The broker sends DISCONNECT 0x93 and closes, the client is still writing PUBRELs, and it gets `BrokenPipeError` before it reads the DISCONNECT. This time it failed in every run. Run on its own in a cell, it passed 1 of 3 on this build and 2 of 3 on main.

`test_request_response` subscribes the requester, waits for its SUBACK, subscribes the responder, then waits on the requester's SUBACK list again, which already has one entry, so it publishes the request at once. When the responder's SUBSCRIBE hasn't reached the cell by then, the request goes past it. From the spread capture (Unix seconds, `c28` the requester, `c29` the responder):

```
1796604057.047 c29 C>S SUBSCRIBE  820c000b000006546f7069634106
1796604057.047 c28 C>S PUBLISH    32210006546f7069634100130f08...72657175657374
1796604057.048 c28 S>C PUBACK     40020013
1796604057.048 c29 S>C SUBACK     9004000b0002
```

The PUBACK in that capture is the fixed one, four bytes.

## Fixed in earlier runs

### A delayed will was lost in a cell when the will delay was at least the session expiry

Test: `test_will_delay` (5.0), third phase, cell and spread. Fixed in `f073d7e` (2 November 2026) and confirmed by the second run. `clusterWill` clamped the delay to the session expiry, so the will was due at the same moment the session key's TTL ran out, and when the timer fired `tryFire` found no key, took that as "the session came back and cancelled the will", and dropped it. The fix keeps a key that holds a delayed will until the will is due plus twice the time it takes to declare a silent node dead. `TestDelayedWillAtSessionExpiry` and `TestDeadNodeDelayedWillAtSessionExpiry` in `broker/clusterlive_test.go` cover it, and it passed again in the cell and in spread on this run.

## Other things we saw

mochi logs `client keepalive is below minimum recommended value` for every suite connection with keep alive 0 or 5, at WARN. It's noise from the suite's settings. The other WARNs are mochi's for the suite's deliberate protocol violations (a bad protocol name, a second CONNECT, topic alias 0, the receive maximum), one `unspecified error` per 3.1.1 run for the refused persistent session with an empty client ID in `test_zero_length_clientid` (main logs it too), and `nats disconnected` lines at shutdown.

The second run's cell twice failed to start, with n1's embedded NATS server never ready. It didn't happen this time, in either cell run or in any of the ten single-test cells we started by hand.

3.1.1 `test_offline_message_queueing` prints that the server doesn't queue QoS 0 messages for offline clients, and `test_overlapping_subscriptions` prints that it sends one message for all overlapping subscriptions. Both are informational and both tests pass.

The mochi-global `$SYS` and per-tenant namespacing failures that the design notes predicted still haven't shown up: the suite doesn't test either.
