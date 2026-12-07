# Paho interoperability results

Fourth run of the Eclipse Paho interoperability suite against Tether, on 7 December 2026. It goes after the four MQTT 5.0 tests that still failed on a single node after the third run (6 December): `test_flow_control2`, `test_server_keep_alive`, `test_server_topic_alias` and `test_subscribe_failure`. Two of them now pass, and the other two can't pass against Tether, for reasons below. How to rerun it is in [README.md](README.md).

| | |
|---|---|
| Suite | `eclipse/paho.mqtt.testing` at `fdab9d2b1ce125385135e5d9f282a0ad315268cc` (31 October 2026), same as every earlier run |
| Tether | `0f4c873`: main at `97218fe`, plus the two commits this run is about (`05b39cb`, `0f4c873`) |
| Protocol library | mochi-mqtt v2.7.9 |
| Machine | MacBook Pro, Apple M5 Max, 18 cores, 128 GiB, macOS 27.2.1 |
| Toolchain | Go 1.27.4, Python 3.15.2 |
| Auth and grants | any client into one tenant, `#` for publish and subscribe, keep alive capped at 60 seconds (`-max-keep-alive`, the harness default) |

## Totals

| Run | Pass | Fail | Base (`97218fe`) | Third run |
|---|---|---|---|---|
| MQTT 3.1.1, single node | 8 of 10 | 2 | 8 of 10 | 8 of 10 |
| MQTT 3.1.1, three-node cell | 8 of 10 | 2 | 8 of 10 | 8 of 10 |
| MQTT 3.1.1, cell, spread | 8 of 10 | 2 | | 8 of 10 |
| MQTT 5.0, single node | 25 of 27 | 2 | 22 of 27 | 23 of 27 |
| MQTT 5.0, three-node cell | 25 of 27 | 2 | 24 of 27 | 23 of 27 |
| MQTT 5.0, cell, spread | 25 of 27 | 2 | | 22 of 27 |

"Spread" means `run.sh ... spread`: the suite's connections go round-robin across the three nodes, so its two clients sit on different nodes. In the plain cell runs both clients connect to n1 and only the cell machinery behind it is shared.

The base column is `run.sh` on `97218fe` before any change, which is how we got the exact list to work on. It failed the four tests above on a single node, plus `test_request_response`, the suite's own race (more below). In the cell the base passed `test_flow_control2`, which it does about half the time there.

With the fixes we ran `run.sh` twice, once plain and once with `spread`, so the single-node rows come from two runs. They agreed test for test. The only 5.0 failures left in every run are `test_server_topic_alias` and `test_subscribe_failure`. 3.1.1 is unchanged.

## The four tests

| Test | Before | Now | Whose it was | What happened |
|---|---|---|---|---|
| test_flow_control2 | ERROR on a single node every run, about half the cell runs | ok in all four runs | Tether's | Fixed: the broker closed its socket outright, and the reset that followed threw away the DISCONNECT 0x93 before the client read it. See fix 1. |
| test_server_keep_alive | FAIL everywhere | ok in all four runs | Tether's, as a missing setting | Fixed: `max_keep_alive` caps a 5.0 client's keep alive and puts Server Keep Alive on the CONNACK. The harness sets it to 60, the suite's reference broker value. See fix 2. |
| test_server_topic_alias | FAIL everywhere | FAIL everywhere | deliberate | The test wants the broker to assign topic aliases on delivery. The design keeps aliases off in both directions, and MQTT 5 never requires a server to use one. |
| test_subscribe_failure | FAIL everywhere | FAIL everywhere | the harness | The test wants `test/nosubscribe` refused. Grants only allow, and the same client also subscribes to `+/+`, which covers it. |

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
| test_dollar_topics | ok | ok | ok | |
| test_flow_control1 | ok | ok | ok | |
| test_flow_control2 | ok | ok | ok | fixed (was ERROR) |
| test_keepalive | ok | ok | ok | |
| test_maximum_packet_size | ok | ok | ok | |
| test_offline_message_queueing | ok | ok | ok | |
| test_overlapping_subscriptions | ok | ok | ok | |
| test_payload_format | ok | ok | ok | |
| test_publication_expiry | ok | ok | ok | |
| test_redelivery_on_reconnect | ok | ok | ok | |
| test_request_response | ok | ok | ok | spread ok (was FAIL), the suite's race |
| test_retained_message | ok | ok | ok | |
| test_server_keep_alive | ok | ok | ok | fixed (was FAIL) |
| test_server_topic_alias | FAIL | FAIL | FAIL | deliberate |
| test_session_expiry | ok | ok | ok | |
| test_shared_subscriptions | ok | ok | ok | |
| test_subscribe_failure | FAIL | FAIL | FAIL | harness |
| test_subscribe_identifiers | ok | ok | ok | |
| test_subscribe_options | ok | ok | ok | |
| test_unsubscribe | ok | ok | ok | |
| test_user_properties | ok | ok | ok | |
| test_will_delay | ok | ok | ok | |
| test_will_message | ok | ok | ok | |
| test_zero_length_clientid | ok | ok | ok | |

Nothing timed out.

## Every failure left, sorted

Line numbers are for `0f4c873`. mochi paths are in `github.com/mochi-mqtt/server/v2@v2.7.9`, and suite paths are relative to its `interoperability/` directory.

| Test | Where | What the test wants | What Tether did | Verdict | Where it's decided |
|---|---|---|---|---|---|
| test_subscribe_failure (3.1.1, 5.0) | every run | SUBACK 0x80 for `test/nosubscribe` | granted QoS 2 | harness | `interop/main.go` grants `#`, which covers the topic. Grants only allow, and the suite's cleanup subscribes to `#` (`client_test5.py:72`). |
| test_dollar_topics (3.1.1) | every run | a QoS 1 publish to `$TopicA/B` that nobody's `+/+` sees | ACL refused the publish and closed the connection without a byte | harness | `topic/topic.go:145`: a `#` grant never covers a `$` topic. Passes with `-grant '#,$TopicA/#'`. |
| test_server_topic_alias (5.0) | every run | the broker assigns a topic alias on delivery | no alias | deliberate | Off in both directions by design (design doc, protocol table). `caps.TopicAliasMaximum = 0` at `broker/broker.go:240` and `cl.Properties.Props.TopicAliasMaximum = 0` at `broker/hook.go:513`. |

## Fixed in this run

### 1. A DISCONNECT never reached a client that was still writing

Test: `test_flow_control2` (5.0). Commit `05b39cb`.

The test publishes 1025 QoS 2 messages without reading anything, one over the broker's receive maximum of 1024. The broker answers the first 1024 with PUBRECs, sends DISCONNECT 0x93 for the last one and closes the connection, all of which is right (mochi's `server.go:864` on a single node, `broker/clusterlog.go:576` in a cell). Then the client reads its socket one packet at a time and answers each PUBREC with a PUBREL before it gets to the DISCONNECT behind them.

The trouble was the close. Once the broker had closed its socket, the kernel answered the client's first PUBREL with a TCP reset, and a reset throws away whatever the client hasn't read yet. So the client's next write got `BrokenPipeError` (`mqtt/clients/V5/internal.py:85`), and the 0x93 that said why never reached it. That's not a suite quirk. Any client that is mid-write when the broker gives up on it loses the reason the same way: a publish over the receive maximum, a takeover, a kick, a refused CONNECT with a packet pipelined behind it. The test passed about half the time in a cell only because the cell's PUBRECs wait for JetStream, so the DISCONNECT sometimes went out before most of them.

The TCP and TLS listeners now close the way HTTP servers have for years (`broker/linger.go`). Close sends FIN after what was already written, and a goroutine keeps reading and discarding what the client still sends, until the client closes its end, 2 seconds pass or 1 MiB has come in. Then the socket closes. For mochi nothing changes: the connection is closed the moment it asks, every read, write and deadline after that fails with `net.ErrClosed`, and a read that was blocked returns at once. WebSocket connections are mochi's own listener and aren't covered.

`TestDisconnectReachesWritingClient` (`broker/wire_test.go`) does what the suite does with a receive maximum of 256, on a single node and in a one-node cell: 257 QoS 2 publishes, a PUBREL for every PUBREC, and it wants DISCONNECT 0x93 and then a clean close. Without the change it fails in both modes with `writev: broken pipe`.

Running that test 50 times under `-race` turned up a second bug, in the cell only: about one run in twenty, a PUBREC for an earlier publish came after the DISCONNECT 0x93, which MQTT-3.14.4-1 doesn't allow. The cell's publish pipe writes acks as JetStream commits come back, on its own goroutine, so one could land between the DISCONNECT and the close. Before the DISCONNECT the pipe now stops its acks and waits out one already being written, for at most the second `disconnect` waits anyway (`pubPipe.stopAcks`, `broker/clusterlog.go:610`). The same test checks that nothing follows the DISCONNECT, and it passed 30 runs of 30 under `-race` after the change.

### 2. No way to cap a client's keep alive

Test: `test_server_keep_alive` (5.0). Commit `0f4c873`.

The test connects with keep alive 120 and wants Server Keep Alive 60 on the CONNACK, the value the suite's reference broker is started with (`mqtt/brokers/start.py:155`). Server Keep Alive is optional in MQTT 5, so Tether wasn't wrong to leave it out. But the third run already flagged the gap behind it: Tether had no say over a client's keep alive, so a device asking for 65535 seconds could sit on a dead connection for about 27 hours, and one asking for 0 for good.

`broker.Config.MaxKeepAlive` (`tether.broker.max_keep_alive`) now caps it. A 5.0 client asking for more than the cap, or for none, gets the cap as Server Keep Alive and must use it [MQTT-3.2.2-21], and the broker times the connection out at one and a half times it. mochi already supports this from a hook (`cl.State.ServerKeepalive`, `server.go:615`), so no mochi patch was needed: `capKeepAlive` (`broker/hook.go:669`) sets it in OnSessionEstablish, before the CONNACK and before the read loop sets its first deadline. A 3.1.1 client keeps its own, because 3.1.1 has no way to tell it. The cap is off by default. Turning it on in production is a decision for whoever runs the fleet, and the design doesn't ask for it.

The harness now sets it to 60 seconds (`-max-keep-alive`, default `60s`). One difference from the reference broker: that broker leaves a client that asked for keep alive 0 alone, and Tether caps it too, so every suite connection now gets `200e00000b13003c2104002700100000` (Server Keep Alive 60, Receive Maximum 1024, Maximum Packet Size 1 MiB). The suite's connections never sit idle for 90 seconds, so nothing else changed, and `test_keepalive` still passes.

`TestServerKeepAlive` (`broker/wire_test.go`) runs with a 1 second cap on a single node and in a one-node cell. Keep alive 0 and 120 both get Server Keep Alive 1 and are closed once they go quiet, keep alive 1 gets no property, and a 3.1.1 client asking for 120 gets the plain four-byte CONNACK and is still connected two seconds later.

## Why the other two can't pass

### test_server_topic_alias: deliberate

The test sets Topic Alias Maximum 1 on its CONNECT and wants the broker to replace the topic of the second and third deliveries with an alias. Tether never assigns one. The design keeps topic aliases off in v1 in both directions (design doc, the Topic aliases row of the decisions table), and the spec leaves it to the sender: a client's Topic Alias Maximum only sets how many aliases a server may use, it never obliges the server to use any. So the test is stricter than MQTT 5.

The design's reason, that mochi runs the publish ACL before it resolves an alias, only applies to aliases a client sends. Aliases the broker sends wouldn't have that problem, and they'd save bandwidth on long topics. That's a design change, though, and the inbound half has to stay off either way. `test_client_topic_alias` passes; it checks that the broker refuses alias 0.

### test_subscribe_failure: the harness

The test wants a SUBSCRIBE to `test/nosubscribe` refused with 0x80, and with the harness's `#` grant the broker grants QoS 2. MQTT never requires a broker to refuse any filter; the suite's reference broker is configured with this one. To pass, the harness would need a grant set that covers everything else the suite does but not `test/nosubscribe`, and there isn't one. Tether's grants only allow, and a SUBSCRIBE is checked by whether a grant covers the whole filter. The client that runs this test (`myclientid`) subscribes to `+/+` in other tests (`client_test5.py:164`, `:238`, `:590`), and any grant that covers `+/+` covers `test/nosubscribe`. The suite's cleanup also subscribes to `#`. So even grants keyed on the client ID can't do it, and skipping this test is the honest option for this harness.

## The suite's own race

`test_request_response` failed once on a single node in the base run, where the third run had only seen it fail in spread. It's the same race: the test subscribes the responder and then waits on the requester's SUBACK list, which already has an entry, so it publishes the request at once (`client_test5.py:682`). A single node handles each connection on its own goroutine, so the responder's SUBSCRIBE can lose to the requester's PUBLISH there too. It passed in all four 5.0 runs with the fixes, which says nothing either way.

## Not gaps, but worth a decision

Message expiry. Every delivered message still carries a Message Expiry Interval of 86400, on a single node and in the cell, even when the publisher set none (the suite prints it in the `test_server_topic_alias` failure). That's mochi's `MaximumMessageExpiryInterval` default (`server.go:70`, applied on write in `clients.go:535`). MQTT 5 says a message without one doesn't expire, so a message queued for an offline device now drops after a day. That may well be what you want for a fleet, but it should be a choice written down somewhere.

Keep alive. `max_keep_alive` is off by default, which leaves the 27 hour case above as it was until somebody sets it.

## Not Tether bugs, in more detail

`test_dollar_topics` (3.1.1) publishes QoS 1 to `$TopicA/B`. A `#` grant never covers a `$` topic, so the ACL refuses it. 3.1.1 has no failure ack, so the connection closes, and the client then trips over its own unacknowledged publish when the test disconnects (`mqtt/clients/V311/main.py:193`). The suite's own comment on the test says a server may refuse `$` publishes and the test should then be left out. With `-grant '#,$TopicA/#'` it passes. On 5.0 the refusal is a PUBACK 0x87 and the test passes anyway.

## Fixed in earlier runs

### A single node echoed the publisher's user properties onto its PUBACK

Commit `cb4a181`. mochi builds every PUBACK, PUBREC, PUBREL and PUBCOMP from the properties of the packet it answers (`buildAck`, `server.go:1137`). A 5.0 publish with user properties got them back on its PUBACK or PUBREC, and a QoS 1 PUBACK also carried reason code 0x01, which isn't a PUBACK reason. The suite's client refuses an ack longer than 4 bytes (`mqtt/formats/MQTTV5/MQTTV5.py:1108`), its receive thread died, and three single-node tests went with it. The cell writes its own PUBACK and PUBREC, so it passed those tests, but writing the test turned up one more echo: mochi's PUBCOMP in a cell copied a PUBREL's user properties too.

`Broker.Start` now sets `Compatibilities.NoInheritedPropertiesOnAck` (`broker/broker.go`). `buildAck` then starts from empty properties, and mochi's encoder writes no reason byte for a success with no properties (`packets/packets.go:712`), so a success is `40 02 <id>` on a single node and in a cell alike. The flag does nothing else in mochi. `TestAckCarriesNoPublishProperties` (`broker/wire_test.go`) checks the PUBACK, the PUBREC and the PUBCOMP byte for byte, on a single node and in a one-node cell.

### A 3.1.1 client got a DISCONNECT when its publish was refused

Commit `09728ce`. MQTT 3.1.1 only lets a client send DISCONNECT, and it has no failure ack. When a server refuses a publish it must either ack it as normal or close the connection (MQTT-3.3.5-2). The design rules out the ack: a PUBACK says the message is on durable storage, and a refused one isn't. So the connection closes, without the DISCONNECT that both modes used to write first.

`disconnect` (`broker/broker.go`) now stops a client below 5.0 without writing anything. That covers every disconnect Tether makes, not just the refused publish: an admin kick, a revoked key, a lost session, a fenced node. On a single node mochi decided the refusal itself and wrote the DISCONNECT before Tether saw the packet, so the publish ACL moved from `OnACLCheck` to `OnPublish` (`broker/hook.go`), the way the cell already did it. A refused 5.0 publish there now gets the cell's five bytes, PUBACK or PUBREC 0x87 with no reason string, where mochi used to add "not authorized". Every refusal is still counted and audited. `TestRefusedPublish311ClosesSilently` and `TestRefusedPublishAck5` cover both modes.

The broker logs show it too. A refused 3.1.1 publish used to log two `not authorized` WARNs from mochi, and now it logs nothing above Debug.

### A 3.1.1 client got DISCONNECT 0x8E on a takeover

A 3.1.1 client whose session was taken over got DISCONNECT 0x8E, on a single node and in a cell. That one was mochi's: `inheritClientSession` (`server.go:564`) calls `DisconnectClient` on the old connection whatever its version, before any Tether hook runs. The suite doesn't test a takeover, so it never showed up in the scores, and the third run's numbers stood. A same-node takeover in a cell went through the same mochi code, and the new test failed there too before the fix.

`OnPacketEncode` now turns any DISCONNECT bound for a 3.1.1 client into a packet type mochi can't encode (`unsendable`, `broker/hook.go`), so the write fails and nothing reaches the wire. `DisconnectClient` stops the client straight after with the code it was given, so the connection still closes and the audit still records 0x8E. That also covers mochi's other two DISCONNECTs, a publish over the receive maximum and a listener closing. `TestTakeoverDisconnect` (`broker/wire_test.go`) checks both modes: the old 3.1.1 connection closes without a byte, a 5.0 one still gets DISCONNECT 0x8E, and both takeovers are audited.

### A delayed will was lost in a cell when the will delay was at least the session expiry

Test: `test_will_delay` (5.0), third phase, cell and spread. Fixed in `f073d7e` (2 November 2026) and confirmed by the second run. `clusterWill` clamped the delay to the session expiry, so the will was due at the same moment the session key's TTL ran out, and when the timer fired `tryFire` found no key, took that as "the session came back and cancelled the will", and dropped it. The fix keeps a key that holds a delayed will until the will is due plus twice the time it takes to declare a silent node dead. `TestDelayedWillAtSessionExpiry` and `TestDeadNodeDelayedWillAtSessionExpiry` in `broker/clusterlive_test.go` cover it, and it passed again in the cell and in spread on this run.

## Other things we saw

mochi logs `client keepalive is below minimum recommended value` for every suite connection with keep alive 0 or 5, at WARN. It's noise from the suite's settings, and it's logged before the cap raises a 0 to 60. The other WARNs are mochi's for the suite's deliberate protocol violations (a bad protocol name, a second CONNECT, topic alias 0, the receive maximum), one `unspecified error` per 3.1.1 run for the refused persistent session with an empty client ID in `test_zero_length_clientid` (main logs it too), and `nats disconnected` lines at shutdown.

3.1.1 `test_offline_message_queueing` prints that the server doesn't queue QoS 0 messages for offline clients, and `test_overlapping_subscriptions` prints that it sends one message for all overlapping subscriptions. Both are informational and both tests pass.

The mochi-global `$SYS` and per-tenant namespacing failures that the design notes predicted still haven't shown up: the suite doesn't test either.
