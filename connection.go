package grabbit

import (
	"context"
	"errors"
	"net/url"
	"sync/atomic"
	"time"

	latch "github.com/LucaWolf/go-notifying-latch"
	amqp "github.com/rabbitmq/amqp091-go"
)

// Connection wraps a [SafeBaseConn] with additional attributes
// (impl. details: rabbit URL, [ConnectionOptions] and a cancelling context).
// Applications should obtain a connection using [NewConnection].
type Connection struct {
	baseConn  SafeBaseConn         // supporting amqp connection
	address   string               // where to connect
	blocked   latch.NotifyingLatch // TCP stream status
	opt       ConnectionOptions    // user parameters
	connected latch.NotifyingLatch // establishment internally tracked status
	managed   latch.NotifyingLatch // managing goroutine status
	closing   atomic.Bool          // termination requested on this side (see recover)
}

// AwaitManager waits till the managing goroutine is in the desired state or timeout expires.
// Provided as a helper tool to confirm the lifespan of the Connection has expired
// (no goroutine leak) when closed and not usually called from the user application layer.
func (conn *Connection) AwaitManager(active bool, timeout time.Duration) bool {
	return awaitOnLatch(&conn.managed, conn.opt.ctx, active, timeout)
}

// AwaitStatus waits till the connection is in the desired state or timeout expires.
// Pass 'true' for testing open/ready, 'false' for testing if closed.
//
// This is a bit safer than [IsClosed] method since it tracks an internal state that
// flow wraps (after) the base amqp.Connection status change.
func (conn *Connection) AwaitStatus(connected bool, timeout time.Duration) bool {
	return awaitOnLatch(&conn.connected, conn.opt.ctx, connected, timeout)
}

// NewConnection creates a new managed Connection object with the given address, configuration, and option functions.
//
// Example Usage:
//
//	  conn := NewConnection("amqp://guest:guest@localhost:5672/", amqp.Config{},
//		  WithConnectionOptionContext(context.Background(),
//		  WithConnectionOptionName("default"),
//		  WithConnectionOptionDown(Down),
//		  WithConnectionOptionUp(Up),
//		  WithConnectionOptionRecovering(Reattempting),
//		  WithConnectionOptionNotification(connStatusChan),
//	  )
//
// Parameters:
//   - address: the address of the connection.
//   - config: the AMQP configuration.
//   - optionFuncs: variadic option functions to customize the connection options.
//
// Returns: a new Connection object.
func NewConnection(address string, config amqp.Config, optionFuncs ...func(*ConnectionOptions)) *Connection {
	opt := ConnectionOptions{
		notifier: make(chan Event),
		name:     "conn.default",
		delayer:  NewDefaultDelayer(),
		ctx:      context.Background(),
	}
	for _, optionFunc := range optionFuncs {
		optionFunc(&opt)
	}
	opt.ctx, opt.cancelCtx = context.WithCancel(opt.ctx)

	conn := &Connection{
		baseConn:  SafeBaseConn{},
		address:   address,
		opt:       opt,
		connected: latch.NewLatch(true, opt.name),
		managed:   latch.NewLatch(true, opt.name),
		blocked:   latch.NewLatch(false, opt.name),
	}

	// overwrite the connection name
	if len(opt.name) != 0 {
		if config.Properties == nil {
			config.Properties = amqp.NewConnectionProperties()
		}
		config.Properties.SetClientConnectionName(opt.name)
	}

	go func() {
		conn.managed.Unlock()
		defer conn.managed.Lock()

		if !conn.reconnectLoop(config) {
			// initial connection may fail after rmq established;
			if conn.Connection().IsSet() {
				conn.Close()
			}
			return
		}
		conn.manage(config)
	}()

	return conn
}

// setFlow updates the flow control status of the Connection.
//
// It takes a value of type amqp.Blocking as a parameter and updates the
// blocked status of the Connection accordingly. If the value is active, the
// Connection is considered blocked and an EventBlocked event is raised. If
// the value is inactive, the Connection is considered unblocked and an
// EventUnBlocked event is raised.
//
// The function also sets the SourceType to CliConnection, the SourceName to
// the name of the Connection, the Kind to the appropriate EventType based on
// the value, and the Err to a SomeErrFromString value created from the reason
// provided in the value parameter.
//
// The function does not return anything.
func (conn *Connection) setFlow(value amqp.Blocking) {
	evt := Event{
		SourceType: CliConnection,
		SourceName: conn.opt.name,
		Kind:       EventUnBlocked,
	}

	if value.Active {
		evt.Kind = EventBlocked
		evt.Err = SomeErrFromString(value.Reason)
		conn.blocked.Lock()
	} else {
		conn.blocked.Unlock()
	}

	evt.raise(conn.opt.notifier)
}

// refreshCredentials refreshes the credentials of the Connection.
// If the credentials field of the Connection object is not nil it retrieves the password from the credentials object and
// updates the address field of the Connection object with the username included in the URL and the password.
//
// No parameters.
// No return type.
func (conn *Connection) refreshCredentials() {
	if conn.opt.credentials != nil {
		if secret, err := conn.opt.credentials.Password(); err == nil {
			if u, err := url.Parse(conn.address); err == nil {
				u.User = url.UserPassword(u.User.Username(), secret)
				conn.address = u.String()
			}
		}
	}
}

// notificationChannels returns the notification channels for the Connection.
//
// It acquires a lock on the baseConn mutex and releases it when done. If the baseConn.super is not nil,
// it creates and returns two channels: evtClosed for notifying on connection close, and evtBlocked for notifying on connection blockage.
// If the baseConn.super is nil, it returns nil for both channels and an error indicating that the connection is not yet available.
//
// Returns:
//   - chan *amqp.Error: A channel for notifying on connection close.
//   - chan amqp.Blocking: A channel for notifying on connection blockage.
//   - error: An error indicating that the connection is not yet available.
func (conn *Connection) notificationChannels() (chan *amqp.Error, chan amqp.Blocking, error) {
	conn.baseConn.mu.Lock()
	defer conn.baseConn.mu.Unlock()

	if conn.baseConn.super != nil {
		evtClosed := conn.baseConn.super.NotifyClose(make(chan *amqp.Error))
		evtBlocked := conn.baseConn.super.NotifyBlocked(make(chan amqp.Blocking)) // TODO: is this persistent (similar to chan.Flow?)
		return evtClosed, evtBlocked, nil
	}

	return nil, nil, errors.New("connection not yet available")
}

// manage is a function that manages the connection state.
//
// It takes a config parameter of type amqp.Config.
// This function does not return anything.
func (conn *Connection) manage(config amqp.Config) {
	var (
		evtBlocked chan amqp.Blocking
		evtClosed  chan *amqp.Error
		err        error
	)
	recovering := true

	for {
		if recovering {
			evtClosed, evtBlocked, err = conn.notificationChannels()
			if err != nil {
				// FIXME adopt a circuit breaker policy
				// Interruptible retry: cancellation always exits the manage loop.
				// A bare sleep here would spin forever when the context is
				// cancelled while the base connection is unset (see ADR-0006).
				if !delayerCompleted(conn.opt.ctx, conn.opt.delayer, 3) {
					conn.Close() // cancelCtx() called again but idempotent
					conn.connected.Lock()
					return
				}
				continue
			}
			// delayed considered completion: there might be functionality
			// depending on notification being setup
			conn.connected.Unlock()
			recovering = false
		}

		// must wait one of these events
		for {
			innerLoop := false
			select {
			case <-conn.opt.ctx.Done():
				conn.Close() // cancelCtx() called again but idempotent
				conn.connected.Lock()
				return
			case status := <-evtBlocked:
				conn.setFlow(status)
			case err, notifierStatus := <-evtClosed:
				conn.baseConn.reset() // ASAP
				conn.connected.Lock() // ASAP
				if !conn.recover(config, SomeErrFromError(err, err != nil), notifierStatus) {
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

// recover sets the connection with the specified configuration after an error occured.
//
// It raises an event to notify the notifier about the connection going down and checks if the
// callback is allowed to handle the connection going down. If the notifier status is false, it
// resets the base connection and raises an event to notify the notifier about the connection
// being closed. Finally, it checks if the error is set and starts the reconnection loop.
//
// A close notifier that is already closed when it is registered carries no error,
// exactly like a close requested through [Connection.Close]. Only the latter is
// graceful: amqp091-go closes the receiver without an error whenever
// [amqp.Connection.NotifyClose] is called on a connection that is already down,
// so an error-less notification this side did not ask for means the new
// connection died before anything was watching it. Treating that as graceful
// would end the managing goroutine with nothing left to reconnect (see
// ADR-0010); it is recovered instead, after an interruptible pause.
//
// Parameters:
//   - config: the AMQP configuration to reconnect with.
//   - err: an optional error that occurred during the connection.
//   - notifierStatus: a boolean indicating whether the notifier is active.
//
// Returns:
//   - a boolean indicating if the recovery was successful.
func (conn *Connection) recover(config amqp.Config, err OptionalError, notifierStatus bool) bool {
	unwatched := !err.IsSet() && !notifierStatus && !conn.closing.Load() && conn.opt.ctx.Err() == nil
	if unwatched {
		err = SomeErrFromString("connection closed before its close notifier was registered")
	}

	Event{
		SourceType: CliConnection,
		SourceName: conn.opt.name,
		Kind:       EventDown,
		Err:        err,
	}.raise(conn.opt.notifier)

	if !callbackAllowedDown(conn.opt.cbDown, conn.opt.name, err) {
		return false
	}

	if !notifierStatus {
		Event{
			SourceType: CliConnection,
			SourceName: conn.opt.name,
			Kind:       EventClosed,
		}.raise(conn.opt.notifier)
	}
	// no err means gracefully closed on demand
	if !err.IsSet() {
		return false
	}

	if unwatched {
		// Do not spin: a peer that drops every new link during the install window
		// would otherwise reconnect at full speed. Interruptible like every other wait.
		if !delayerCompleted(conn.opt.ctx, conn.opt.delayer, 1) {
			return false
		}
	}

	return conn.reconnectLoop(config)
}

// rebase establishes a new base connection to the AMQP server using the given configuration.
//
// The function takes a `config` parameter of type `amqp.Config` which
// specifies the configuration options for the connection.
//
// It returns a boolean value indicating whether the connection was
// successfully established.
func (conn *Connection) rebase(config amqp.Config) bool {
	result := true
	kind := EventUp
	optError := OptionalError{}

	conn.refreshCredentials()

	if super, err := amqp.DialConfig(conn.address, config); err != nil {
		optError = SomeErrFromError(err, true)
		kind = EventCannotEstablish
		result = false
	} else {
		conn.baseConn.set(super)
	}

	Event{
		SourceType: CliConnection,
		SourceName: conn.opt.name,
		Kind:       kind,
		Err:        optError,
	}.raise(conn.opt.notifier)
	callbackDoUp(result, conn.opt.cbUp, conn.opt.name)

	return result
}

// reconnectLoop is a function that handles the reconnection process for the Connection struct.
//
// It takes in a config parameter of type amqp.Config.
// It returns a boolean value indicating whether the reconnection was successful or not.
// If a callback function callbackAllowedRecovery returns false or a delayer function delayerCompleted returns false, it returns false.
func (conn *Connection) reconnectLoop(config amqp.Config) bool {
	retry := 0
	for {
		retry = (retry + 1) % 0xFFFF
		if !callbackAllowedRecovery(conn.opt.cbReconnect, conn.opt.name, retry) {
			return false
		}

		if conn.rebase(config) {
			return true
		}
		if !delayerCompleted(conn.opt.ctx, conn.opt.delayer, retry) {
			return false
		}
	}
}
