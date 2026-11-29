# An unwatched close is not a graceful close

`recover` in both objects ends the managing goroutine when the close
notification carries no error ("gracefully closed on demand"). That reading is
correct for a close this side requested, and it is the only way to stop the
loop when the application calls `Close()`.

It is wrong for one specific interleaving. A recovered base object is installed
and only afterwards watched:

| Object | Install window (`rebase` → `manage`) |
| --- | --- |
| `Connection` | `amqp.DialConfig` → `SafeBaseConn.set` → `EventUp` → `WithConnectionOptionUp` callback → `manage` → `notificationChannels` |
| `Channel` | `conn.Channel()` → `SafeBaseChan.set` → `EventUp` → `WithChannelOptionUp` callback → `makeTopology` → `refreshNotifiers` → `NotifyClose` |

If the link dies inside that window, `amqp091-go` has already run the
object's `shutdown` (`noNotify = true`), and `NotifyClose` answers by closing
the receiver without an error. (Re-verified on `v1.17.0`, the version this
repository pins: `NotifyClose` still closes the receiver while `noNotify` is
set.) The loop then reads `(nil, false)`, takes it for
a graceful close and returns. Nothing reconnects, and the only diagnostics are
an `EventDown` **without** an error followed by `EventClosed` — an outage
reported as an intentional shutdown.

The channel window is the wider of the two because `makeTopology` runs inside
it: a connection-level failure during topology declaration (a broker that
rejects a declare by closing the connection, a broker restart, a load balancer
dropping the link) leaves the publisher or consumer closed forever while the
connection itself recovers cleanly. Every publish then fails with `504
channel/connection is not open` until the process restarts. This is the same
failure mode reported against `wagslane/go-rabbitmq` in
[`fedorkanin/go-rabbitmq-reconnect-race`](https://github.com/fedorkanin/go-rabbitmq-reconnect-race);
grabbit carried it with a different trigger (topology instead of a publish
holding the channel lock) and the same outcome.

## Decision

The error-less notification is read as graceful only when this side asked for
the termination:

- `Connection` and `Channel` gain a `closing` flag, stored before the base
  object is touched in `Close()`;
- `recover` treats `!err.IsSet() && !notifierStatus` as an unwatched close
  unless `closing` is set or the object's context is already cancelled (a
  cancelled parent context is the connection's shutdown propagating to its
  channels). A channel also accepts its connection's flag: closing a connection
  broadcasts an error-less close to every channel, and that close *was*
  requested here;
- an unwatched close is recovered, not ignored: a synthetic
  `OptionalError` ("connection/channel closed before its close notifier was
  registered") is raised with the usual `EventDown`/`EventClosed` pair, the
  `WithConnectionOptionDown`/`WithChannelOptionDown` veto still applies, and the
  loop re-enters `reconnectLoop`;
- the retry is preceded by `delayerCompleted(ctx, delayer, 1)` (200 ms with the
  default delayer, interruptible) so a peer that drops every new link inside the
  window cannot drive a full-speed reconnect loop.

Graceful closes are untouched: `Close()` sets `closing` first, so the loop reads
its own close as graceful even if the notifier fires before the context is
cancelled.

## Rejected alternatives

- **Only move the registration earlier.** Registering `NotifyClose` right after
  `DialConfig`/`conn.Channel()` shrinks the window to the driver call but cannot
  close it: a link that dies there still produces a closed, error-less receiver.
  Ordering narrows the exposure; it does not remove the misreading.
- **Test `Super().IsClosed()` in `recover`.** Both `manage` loops reset the base
  object to `nil` before calling `recover` (`connection.go`, `channel.go`), so
  the dead object is no longer reachable there, and re-reading it would race
  with the replacement installed by `rebase`.
- **Test `ctx.Err()` alone.** `Close()` cancels the context *after* closing the
  base object, so the notifier can fire while `ctx.Err()` is still nil; that
  ordering would turn every application close into a reconnect attempt. The
  explicit flag removes the race.
- **Treat every error-less close as a failure.** It would reconnect after a
  clean `Close()`, which is the opposite defect (and breaks the
  `Close()`-terminates-recovery contract of
  [ADR-0009](./0009-broker-refusals-of-a-consume-are-terminal.md)).

## Fix or mitigation?

A correction of this library's own reading of the driver's contract, not a
mitigation of a driver gap: `NotifyClose` on a shut-down object closing the
receiver without an error is documented driver behaviour, and the payload is
ambiguous by design. What the driver cannot tell us — whether the close was
requested — grabbit now tracks itself.

The window itself is not eliminated; it is made harmless. A death inside it now
costs one backoff pause and a reconnect instead of the process lifetime.

## Consequences

- **Behaviour change for applications:** an unrequested close that used to end
  a loop silently now surfaces as `EventDown` **with** an error and a reconnect.
  Alerting or logging that keyed on "`EventDown` with no error means we shut it
  down" keeps working, because a requested close still reports no error.
- `EventDown` with no error is now only produced by a close this side requested
  (`Close()`, or a cancelled context reaching the same path).
- The channel no longer dies behind a healthy connection: a publisher whose base
  channel was installed during a connection failure recovers with the
  connection instead of staying dead.
- A pathological peer (every link dies in the window) reconnects at the
  `Delay(1)` cadence instead of spinning.
- `reconnect_window_test.go` pins both paths: `TestConnectionRecoversWhenClosedInInstallWindow`
  and `TestPublisherRecoversWhenClosedInInstallWindow` hold the install window
  open through the public `Up` callback, kill the link, and require a third dial
  / a third `EventUp`. Both fail without this decision (verified by disabling
  the synthetic error) and pass with it.
