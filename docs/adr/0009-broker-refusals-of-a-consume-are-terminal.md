# Broker refusals of a consume are terminal

A consumer that cannot be attached is refused by the broker with a channel-level
exception: `basic.consume` answered by `channel.close`
(`403 ACCESS_REFUSED` for a queue already taken by an exclusive consumer,
`404 NOT_FOUND` for a missing queue, `405 RESOURCE_LOCKED` for a queue owned by
another connection, `406 PRECONDITION_FAILED` for drifted consumer arguments).
The amqp driver reports the error and the channel is gone — retrying the same
request requires a fresh channel.

`Channel.manage` used to treat that error like any other channel failure: rebase,
re-declare topology, consume again. Because the refusal reproduces verbatim, the
loop never converged: a fresh channel per cycle at a flat ~800 ms cadence
(`recover` → `reconnectLoop` resets its attempt counter), no terminal signal for
the application, the connected latch never unlocking, and the manage goroutine
never returning. The observable symptom was "creating a second consumer on an
exclusively consumed queue locks": the consumer never became ready and never
failed either.

## Decision

A refusal returned by the consume request itself is terminal for that channel:

- the consume setup is the only place that knows the failure came from
  `basic.consume`, so it is classified there (`consumeRefused`, a code check on
  `*amqp.Error`) and handed to `Channel.recover` as an explicit argument;
- `recover` raises the `EventDown` event and honours the `WithChannelOptionDown`
  veto as usual, then — for a refusal — resets the base channel, raises
  `EventUnrecoverable` with the original amqp error, and returns `false`, which
  ends `manage` and locks the `managed` latch;
- the channel is then closed: `IsClosed()` is true, every guarded operation
  returns `amqp.ErrClosed`, and `Close()` is a clean no-op.

`Event.Err` therefore still carries the untouched `*amqp.Error`: applications can
inspect the broker code with `errors.As` instead of decoding a library wrapper.

The application owns the retry that remains meaningful: recreate the consumer
when the conflicting consumer is gone (a fresh consumer on the same queue works
immediately, as the integration test asserts), move the exclusive consumer to its
own queue, or veto earlier through `WithChannelOptionDown`.

Only the consume request path is classified. A `403/404/405/406` delivered
through the close notifier (a publish authorization failure, a queue deleted
under a running consumer) stays on the recovery path, because re-declaring the
topology during recovery can genuinely repair it.
## Channel recovery became interruptible

`ADR-0006` stated the channel's notifier-failure pause "is bounded (it follows a
`recover` call that already observed the context), so it cannot spin forever".
That was wrong in one important case: `recover` returns `true` whenever `rebase`
succeeds, and `rebase` only consults the context when it fails. With a healthy
connection and a failing consume, `reconnectLoop` never looked at the context, so
`Close()` (or a cancelled parent context) could not stop the loop at all. Measured
before the fix: the manage goroutine still running after `Close()`, and one amqp
channel opened per cycle without being closed (23 open channels in 20 s, growing
until the broker's `channel_max`).

Two guards close that gap, matching the connection twin from ADR-0006:

- `manage` checks `ctx.Err()` at the top of every outer iteration, and the
  post-`recover` pause is `delayerCompleted(ctx, delayer, 3)` instead of a bare
  `time.After`;
- `reconnectLoop` checks `ctx.Err()` before each `rebase`.

`rebase` also releases the channel it displaces (`SafeBaseChan.set` returns the
previous channel, closed outside the mutex) so an abandoned rebase cannot
accumulate open channels.

## Known remainder

`ConsumerNoWait` accepts a consume without waiting for the broker's answer, so a
refusal arrives through the close notifier and stays on the recovery path
(bounded only by the caller's cancellation). That is consistent with the
repository's rule that abandonment is caller-driven; the context guards above
make it stoppable, and the terminal classification only covers requests whose
answer is awaited.

## Fix or mitigation?

Only the notifier buffering touches a driver gap; the rest are corrections of
this library's own behaviour. The distinction is recorded in the loop contract
comment of `Channel.manage` so it survives future edits:

| Change | Kind | Owner |
| --- | --- | --- |
| Terminal consume refusal (`EventUnrecoverable`) | Fix | grabbit (unbounded, non-converging retry) |
| Context tests in `manage` / `reconnectLoop`, interruptible pause | Fix | grabbit (`Close` could not stop the loop) |
| `rebase` releases the displaced channel | Fix | grabbit (channel leak up to `channel_max`) |
| Buffered `Closed`/`Cancel`/`Flow`/`Return` notifiers | Mitigation | amqp091-go (`Channel.call` can block; #253) |

What is *not* claimed: the driver's blocking is not fixed. If an amqp call wedges,
it holds `SafeBaseChan.mu`, so guarded operations and `Close` queue behind it, and
the driver has no RPC timeout. Buffering removes one common way to reach that
state; it cannot make a wedged call return.

## Consequences

- An unusable consumer now reports `EventConsume` followed by `EventUnrecoverable`
  and stops; no goroutine, latch, or channel is left behind (suite goleak harness
  covers the terminal path).
- `Close()` terminates channel recovery in every state, so applications may rely
  on it instead of closing the whole connection.
- Publishing on the same connection is unaffected by a consumer refusal, as before;
  the refusal only ends the offending consumer channel.
- Cycles are replaced by a terminal event: `TestConsumerExclusive`,
  `TestConsumerExclusiveRefusalTerminates`, and
  `TestConsumeRefusalEventCarriesBrokerError` pin the behaviour, and
  `TestChannelCloseDuringRecoveryStopsManager` pins the interruptibility.
