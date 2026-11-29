package grabbit

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	trace "github.com/LucaWolf/grabbit/internal/traceutils"

	latch "github.com/LucaWolf/go-notifying-latch"
	amqp "github.com/rabbitmq/amqp091-go"
)

// Channel wraps the base amqp channel by creating a managed channel.
type Channel struct {
	baseChan  SafeBaseChan         // supporting amqp channel
	conn      *Connection          // managed connection
	paused    latch.NotifyingLatch // flow status when of publisher type
	opt       ChannelOptions       // user parameters
	queue     string               // currently assigned work queue
	notifiers persistentNotifiers  // amqp channel operational notifiers
	connected latch.NotifyingLatch // establishment internally tracked status
	managed   latch.NotifyingLatch // managing goroutine status
	closing   atomic.Bool          // termination requested on this side (see recover)
}

// AwaitManager waits till the managing goroutine is in the desired state or timeout expires.
// Provided as a helper tool to confirm the lifespan of the Connection has expired
// (no goroutine leak) when closed and not usually called from the user application layer.
func (ch *Channel) AwaitManager(active bool, timeout time.Duration) bool {
	return awaitOnLatch(&ch.managed, ch.opt.ctx, active, timeout)
}

// AwaitStatus waits till the channel is in the desired state or timeout expires.
// Pass 'true' for testing open/ready, 'false' for testing if closed.
//
// This is a bit safer than [IsClosed] method since it tracks an internal state that
// flow wraps (after) the base amqp.Channel status change.
func (ch *Channel) AwaitStatus(established bool, timeout time.Duration) bool {
	return awaitOnLatch(&ch.connected, ch.opt.ctx, established, timeout)
}

// NewChannel creates a new managed Channel with the given Connection and optional ChannelOptions.
// There shouldn't be any need to have direct access and is recommended
// using a [Consumer] or [Publisher] instead.
//
// The resulting channel inherits the events notifier, context and delayer
// from the master connection but all can be overridden by passing options.
// Use the 'WithChannelOption<OptionName>' for optionFuncs.
//
// Example Usage:
//
//	  chan := NewChannel(conn,
//	    WithChannelOptionName("myChannel"),
//	    WithChannelOptionDown(Down),
//	    WithChannelOptionUp(Up),
//		WithChannelOptionRecovering(Reattempting),
//		WithChannelOptionNotification(dataStatusChan),
//	    WithChannelOptionContext(ctx),
//	  )
//
// Parameters:
//   - conn: The Connection to associate the Channel with.
//   - optionFuncs: An optional list of functions to modify the ChannelOptions.
//
// Returns: A new Channel object.
func NewChannel(conn *Connection, optionFuncs ...func(*ChannelOptions)) *Channel {
	opt := &ChannelOptions{
		notifier:          conn.opt.notifier,
		name:              "chan.default",
		delayer:           conn.opt.delayer,
		cbNotifyPublish:   defaultNotifyPublish,
		cbNotifyReturn:    defaultNotifyReturn,
		cbProcessMessages: defaultPayloadProcessor,
		ctx:               conn.opt.ctx,
	}
	for _, optionFunc := range optionFuncs {
		optionFunc(opt)
	}
	opt.ctx, opt.cancelCtx = context.WithCancel(opt.ctx)

	ch := &Channel{
		baseChan:  SafeBaseChan{},
		opt:       *opt,
		conn:      conn,
		connected: latch.NewLatch(true, opt.name),
		managed:   latch.NewLatch(true, opt.name),
		paused:    latch.NewLatch(false, opt.name), // active by default
	}

	// The record callback receives no channel handle, so the fallback needs the
	// channel receiver to raise its event. A user callback set via
	// WithChannelOptionProcessRecord is kept.
	if ch.opt.cbProcessRecord == nil {
		ch.opt.cbProcessRecord = ch.defaultRecordProcessor
	}

	go func() {
		ch.managed.Unlock()
		defer ch.managed.Lock()

		if !ch.reconnectLoop() {
			return
		}
		ch.manage()
	}()

	return ch
}

// pause marks the channel as paused or unpaused.
//
// It takes a boolean value as a parameter. Server sends 'false' to suspend traffic.
// The method raises an event to indicate whether the channel is blocked or unblocked,
// and updates the paused value of the Channel accordingly.
func (ch *Channel) pause(value bool) {
	kind := EventUnBlocked

	if value {
		ch.paused.Unlock()
	} else {
		ch.paused.Lock()
		kind = EventBlocked
	}

	Event{
		SourceType: CliChannel,
		SourceName: ch.opt.name,
		Kind:       kind,
	}.raise(ch.opt.notifier)
}

// manage keep the channel alive.
//
// It isolates all notifiers from the 'ch' object and handles various
// cases using a select statement. It listens to the context done channel
// to close the channel and return. It also handles other cases such as
// paused status, published confirmations, returned messages, closed
// errors, and cancellation reasons.
//
// Loop contract — the guards below fall into three groups on purpose, so that a
// future reader can tell what may be simplified and what may not:
//
// Fixes (this library's own defects, see ADR-0009, ADR-0010):
//   - the context tests at the top of each iteration and in reconnectLoop, plus
//     the interruptible pause after a failed refreshNotifiers. Without them a
//     healthy connection keeps rebase succeeding, so Close (or a cancelled parent
//     context) could not stop a channel whose setup keeps failing.
//   - a consume the broker refuses ends the loop through recover instead of being
//     replayed forever at ~800ms per attempt.
//   - rebase releases the base channel it displaces, so unattended recovery cannot
//     accumulate open channels up to the broker's channel_max.
//   - an error-less close notification is graceful only when this side asked for
//     it: a base channel that died inside the install window (before its notifier
//     was registered) is rebuilt instead of ending the loop with the connection
//     still healthy (ADR-0010).
//
// Mitigations (amqp091-go gaps, not fixable from here):
//   - the notifier channels are buffered (see refreshNotifiers): a delivery into an
//     unbuffered notifier blocks the driver's per-channel dispatch goroutine and
//     with it every RPC reply for this channel, including the one Consume waits on
//     (amqp091-go#253). Buffering removes one trigger; it does not fix the driver.
//   - accepted residual risk: a driver call that never returns still holds
//     baseChan.mu, so guarded operations and Close block behind it. The driver
//     exposes no RPC timeout, so no loop here can recover it; only dropping the
//     connection ends the hang.
//
// Unchanged: caller-driven abandonment through a Down/Recovering callback
// returning false, and through context cancellation or Close.
//
// Parameters:
//   - ch: a pointer to the Channel object.
//
// Return type: None.
func (ch *Channel) manage() {
	recovering := true

	for {
		// Fix, not driver hardening: a cancelled context must end the loop even
		// while the channel is still establishing. The recovering branch below
		// never reaches the event select, and rebase keeps succeeding whenever the
		// connection is healthy, so without this check Close (or a cancelled parent
		// context) would leave the goroutine recovering forever (ADR-0009).
		if ch.opt.ctx.Err() != nil {
			ch.abandon()
			return
		}

		if recovering {
			if err := ch.refreshNotifiers(); err == nil {
				// delayed considered completion: there might be functionality
				// depending on consuming/publishing notifications being setup
				ch.connected.Unlock()
				recovering = false
			} else {
				// cannot do these basics even after a recovery/initial link-up?
				// refreshNotifiers only returns an error from the consume request
				// (publisher confirm failures are raised as events), so a refusal
				// code here is a consume the broker will keep refusing.
				// Fix, not driver hardening: replaying it never converges (ADR-0009).
				if !ch.recover(SomeErrFromError(err, true), true, consumeRefused(err)) {
					return
				}
				// Fix, not driver hardening: an interruptible retry, because a
				// successful rebase above must not hide an abandoned channel.
				// (ADR-0006 covers the connection twin.)
				if !delayerCompleted(ch.opt.ctx, ch.opt.delayer, 3) {
					ch.abandon()
					return
				}
				continue
			}
		}

		// must wait one of these events
		for {
			innerLoop := false
			select {
			case <-ch.opt.ctx.Done():
				ch.abandon()
				return
			case status := <-ch.notifiers.Flow:
				ch.pause(status)
			case confirm, notifierStatus := <-ch.notifiers.Published:
				if notifierStatus {
					ch.opt.cbNotifyPublish(confirm, ch)
				}
			case msg, notifierStatus := <-ch.notifiers.Returned:
				if notifierStatus {
					ch.opt.cbNotifyReturn(msg, ch)
				}
			case err, notifierStatus := <-ch.notifiers.Closed:
				ch.baseChan.reset() // ASAP
				ch.connected.Lock() // ASAP
				if !ch.recover(SomeErrFromError(err, err != nil), notifierStatus, false) {
					return
				}
				recovering = true
			case reason, notifierStatus := <-ch.notifiers.Cancel:
				ch.baseChan.reset() // ASAP
				ch.connected.Lock() // ASAP
				if !ch.recover(SomeErrFromString(reason), notifierStatus, false) {
					return
				}
				recovering = true
			// avoid a hot loop
			case <-time.After(120 * time.Second):
				innerLoop = true
			}
			if !innerLoop {
				break
			}
		}
	}
}

// abandon closes the channel and marks it down as the manage loop exits.
// Close is idempotent, so a channel already closed on demand (or replaced by a
// broker error) is left as-is.
func (ch *Channel) abandon() {
	_ = ch.Close() // cancelCtx() called again but idempotent
	ch.connected.Lock()
}

// recover recovers from a channel error and handles the necessary events and callbacks.
//
// Parameters:
//   - ch: a pointer to the Channel object.
//   - err: an OptionalError value representing the error occurred.
//   - notifierStatus: a boolean indicating the status of the notifier.
//   - refused: true when err is a consume request the broker refused (see
//     [consumeRefused]); only the consumer setup path can know this.
//
// Returns:
//   - a boolean value indicating whether the recovery was successful.
//
// A close notifier that is already closed when it is registered carries no error,
// exactly like a close requested through [Channel.Close]. Only the latter is
// graceful: amqp091-go closes the receiver without an error whenever
// [amqp.Channel.NotifyClose] is called on a channel that is already down, so an
// error-less notification this side did not ask for means the new channel died
// before anything was watching it — typically the connection failing while
// topology is declared, which happens between the base channel being installed
// and its notifiers being refreshed. Treating that as graceful would end the
// managing goroutine with a healthy connection and a publisher that can never
// publish again (see ADR-0010); it is recovered instead, after an interruptible
// pause.
//
// A refused consume is terminal: the requested consume cannot succeed while its
// cause stands (another exclusive consumer, a missing queue, a locked queue,
// drifted parameters), so repeating the identical request only tears down and
// rebuilds a channel forever. Such a refusal ends this Channel instead; see
// ADR-0009.
func (ch *Channel) recover(err OptionalError, notifierStatus bool, refused bool) bool {
	// A connection closed on this side takes its channels with it: the driver
	// broadcasts the close to every channel without an error, so the connection's
	// own flag has to count as "requested here" too, or closing a connection would
	// surface as a channel failure and a reconnect attempt.
	unwatched := !refused && !err.IsSet() && !notifierStatus &&
		!ch.closing.Load() && !ch.conn.closing.Load() && ch.opt.ctx.Err() == nil
	if unwatched {
		err = SomeErrFromString("channel closed before its close notifier was registered")
	}

	ch.connected.Lock()
	Event{
		SourceType: CliChannel,
		SourceName: ch.opt.name,
		Kind:       EventDown,
		Err:        err,
	}.raise(ch.opt.notifier)
	// abort by callback
	if !callbackAllowedDown(ch.opt.cbDown, ch.opt.name, err) {
		return false
	}

	if !notifierStatus {
		Event{
			SourceType: CliChannel,
			SourceName: ch.opt.name,
			Kind:       EventClosed,
		}.raise(ch.opt.notifier)
	}

	// no err means gracefully closed on demand
	if !err.IsSet() {
		return false
	}

	if refused {
		ch.baseChan.reset() // nothing usable left behind
		Event{
			SourceType: CliChannel,
			SourceName: ch.opt.name,
			Kind:       EventUnrecoverable,
			Err:        err,
		}.raise(ch.opt.notifier)
		return false
	}

	if unwatched {
		// Do not spin: a connection that keeps failing while the channel is
		// installed would otherwise rebuild a base channel at full speed.
		// Interruptible like every other wait (ADR-0006, ADR-0009).
		if !delayerCompleted(ch.opt.ctx, ch.opt.delayer, 1) {
			return false
		}
	}

	return ch.reconnectLoop()
}

// rebase establishes a new base channel to the AMQP server using the given configuration.
// It sends en event notification with either EventUp or EventCannotEstablish, depending
// on the new channel status.
//
// It returns a boolean value indicating whether the channel was
// successfully established.
func (ch *Channel) rebase(retry int) bool {
	kind := EventUp
	result := true
	optError := OptionalError{}

	connected := ch.conn.AwaitStatus(true, ch.opt.delayer.Delay(retry))
	if !connected {
		Event{
			SourceType: CliChannel,
			SourceName: ch.opt.name,
			Kind:       EventCannotEstablish,
			Err:        SomeErrFromString("connection recovery timeout"),
		}.raise(ch.opt.notifier)
		return false
	}

	if super, err := ch.conn.Channel(); err != nil {
		kind = EventCannotEstablish
		optError = SomeErrFromError(err, true)
		result = false
	} else {
		// Release the channel being replaced. The broker has usually closed it
		// already, but a rebase that was not preceded by a channel-level failure
		// would otherwise leak one open channel per attempt until the broker's
		// channel_max trips. This is a fix, not driver hardening (see the loop
		// contract in [Channel.manage]). Close it outside the lock: it is an amqp
		// call and must not block guarded operations on the new base channel.
		if previous := ch.baseChan.set(super); previous != nil && !previous.IsClosed() {
			_ = previous.Close()
		}
	}

	Event{
		SourceType: CliChannel,
		SourceName: ch.opt.name,
		Kind:       kind,
		Err:        optError,
	}.raise(ch.opt.notifier)
	callbackDoUp(result, ch.opt.cbUp, ch.opt.name)

	return result
}

// reconnectLoop is a function that performs a reconnection loop for a given channel.
//
// The function returns a boolean value, which indicates whether the reconnection loop was successful or not.
// A cancelled context ends the loop before the next attempt: a successful rebase
// must not hide an abandoned channel (fix, see the loop contract in [Channel.manage]).
func (ch *Channel) reconnectLoop() bool {
	retry := 0
	for {
		retry = (retry + 1) % 0xFFFF
		// not wanted
		if !callbackAllowedRecovery(ch.opt.cbReconnect, ch.opt.name, retry) {
			return false
		}
		if ch.opt.ctx.Err() != nil {
			return false
		}

		if ch.rebase(retry) {
			// cannot decide (yet) which infra is critical, let the caller decide via the raised events
			ch.makeTopology()
			return true
		}
		// context cancelled; minimum timer as we already waited the connection up in rebase
		if !delayerCompleted(ch.opt.ctx, ch.opt.delayer, 1) {
			return false
		}
	}
}

// makeTopology creates topology for a channel.
//
// It creates a local isolated channel (chLocal) and handles any errors that occur during this process.
// It then iterates over the topology of the channel and performs the necessary operations based on the topology configuration.
//   - if the topology element is an exchange, it declares the exchange using the declareExchange function.
//   - if the topology element is a queue, it declares the queue using the declareQueue function.
//   - if the topology element is marked as a destination, it saves a copy of the name for back reference.
//
// Finally, it raises an event for each topology element.
func (ch *Channel) makeTopology() {
	// Channels are not concurrent data/usage wise!
	// prefer using a local isolated channel.
	chLocal, err := ch.conn.Channel()
	if err != nil {
		Event{
			SourceType: CliChannel,
			SourceName: "topology.auto",
			Kind:       EventCannotEstablish,
			Err:        SomeErrFromError(err, true),
		}.raise(ch.opt.notifier)
		return
	}
	defer chLocal.Close()

	for _, t := range ch.opt.topology {
		if !t.Declare {
			continue
		}

		var name string
		var optError OptionalError

		if t.IsExchange {
			err := declareExchange(ch.opt.ctx, chLocal, t)
			optError = SomeErrFromError(err, err != nil)
			name = t.Name
		} else {
			queue, err := declareQueue(ch.opt.ctx, chLocal, t)
			optError = SomeErrFromError(err, err != nil)
			name = queue.Name
		}
		// save a copy for back reference
		if t.IsDestination {
			ch.baseChan.mu.Lock()
			ch.queue = name
			ch.baseChan.mu.Unlock()
		}

		Event{
			SourceType: CliChannel,
			SourceName: ch.opt.name,
			TargetName: t.Name,
			Kind:       EventDefineTopology,
			Err:        optError,
		}.raise(ch.opt.notifier)
	}
}

// declareExchange is a function that declares an exchange in RabbitMQ.
//
// It takes in a *amqp.Channel and a *TopologyOptions as parameters.
// It returns an error if the exchange declaration fails or the any binding fails.
func declareExchange(ctx context.Context, ch *amqp.Channel, t *TopologyOptions) error {
	if t.Kind == "" { // default
		t.Kind = "direct"
	}
	err := ch.ExchangeDeclare(t.Name, t.Kind, t.Durable, t.AutoDelete, t.Internal, t.NoWait, t.Args)
	trace.ExchangeDeclare(ctx, t.Name, t.Kind, t.Durable, t.AutoDelete, t.Internal, t.NoWait, t.Args)
	if err == nil && t.Bind.Enabled {
		source, destination := t.GetRouting()
		err = ch.ExchangeBind(destination, t.Bind.Key, source, t.Bind.NoWait, t.Bind.Args)
		trace.ExchangeBind(ctx, destination, t.Bind.Key, source, t.Bind.NoWait, t.Bind.Args)
	}

	return err
}

// declareQueue declares a queue and performs additional operations if successful.
//
// Parameters:
//   - ch: Pointer to an amqp.Channel object.
//   - t: Pointer to a TopologyOptions object.
//
// Returns:
//   - amqp.Queue: The declared queue.
//   - error: set if issues with the declaration or any queue binding operations.
func declareQueue(ctx context.Context, ch *amqp.Channel, t *TopologyOptions) (amqp.Queue, error) {
	queue, err := ch.QueueDeclare(t.Name, t.Durable, t.AutoDelete, t.Exclusive, t.NoWait, t.Args)
	trace.QueueDeclare(ctx, t.Name, t.Durable, t.AutoDelete, t.Exclusive, t.NoWait, t.Args)
	if err == nil {
		// sometimes the assigned name comes back empty. This is an indication of conn errors
		if len(queue.Name) == 0 {
			err = fmt.Errorf("cannot declare durable (%v) queue %s", t.Durable, t.Name)
		} else if t.Bind.Enabled {
			err = ch.QueueBind(queue.Name, t.Bind.Key, t.Bind.Peer, t.Bind.NoWait, t.Bind.Args)
			trace.QueueBind(ctx, queue.Name, t.Bind.Key, t.Bind.Peer, t.Bind.NoWait, t.Bind.Args)
		}
	}

	return queue, err
}
