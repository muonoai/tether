# mochi-mqtt, patched

This is the root package of [mochi-mqtt/server](https://github.com/mochi-mqtt/server) v2.7.9 and its `hooks/storage/badger` package, with the fixes below. The licence is MIT, in `LICENSE.md`. Everything else (`packets`, `system`, `listeners`, `hooks/storage`) is imported from upstream.

It is a copy because the faults are in unexported code that a hook cannot reach, and no upstream release has the fixes.

## What is changed

All of it concerns the messages the server holds for a client until they are acknowledged. The tests are in `window_test.go`.

1. **A client with a small Receive Maximum stopped receiving.** A message with no room in the client's send window was queued, and mochi deleted its record when it sent it. The PUBACK then matched nothing and freed no room, so each queued message cost the client one place for good. The record now stays until the client acknowledges it.
2. **Queued messages are sent in order and as soon as there is room.** `Inflight` keeps an explicit queue. The client's write loop sends from it, after the messages already on their way out, whenever an acknowledgement, a refusal, an expiry or a dropped message frees room.
3. **A resumed session respects the Receive Maximum.** `ResendInflightMessages` sends as many as fit and queues the rest.
4. **Deadlock in `Inflight.NextImmediate`.** It took the read lock twice, and a writer waiting between the two stopped the client for good. It takes it once.
5. **`Inflight.Drop`** is new: it removes a message the client will never acknowledge and frees its room only if it held some. Tether uses it where it discards messages.

One change does not alter behaviour: where a client is refused because the server is full, the error from sending the refusal is discarded with `_ =`, since the connection closes either way. gosec reports it otherwise.

`server_test.go` differs from upstream in two tests: one expects the behaviour in 1, the other listens on free ports instead of 1883.

## Dropping the copy

mochi's unreleased 2.8.0 fixes 4 and the order in 2. It does not fix 1. Once a release has all of them, point the imports back at `github.com/mochi-mqtt/server/v2`, replace `Drop` in `broker/` and delete this directory.
