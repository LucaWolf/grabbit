package grabbit

import (
	"context"
	"errors"
	"log"
	"sync"
	"testing"
	"time"

	latch "github.com/LucaWolf/go-notifying-latch"
	amqp "github.com/rabbitmq/amqp091-go"
)

func TestNewConnection(t *testing.T) {
	connStatusChan := make(chan Event, 32)

	downCallbackCounter.Reset()
	upCallbackCounter.Reset()
	recoveringCallbackCounter.Reset()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	chCounters := &EventCounters{
		Up:     &SafeCounter{},
		Down:   &SafeCounter{},
		Closed: &SafeCounter{},
	}
	go procStatusEvents(ctx, connStatusChan, chCounters, &recoveringCallbackCounter)

	conn := NewConnection(
		CONN_ADDR_RMQ_LOCAL, amqp.Config{},
		WithConnectionOptionName("conn.new"),
		WithConnectionOptionDown(connDownCB),
		WithConnectionOptionUp(connUpCB),
		WithConnectionOptionRecovering(connReconnectCB),
		WithConnectionOptionNotification(connStatusChan),
		WithConnectionOptionContext(ctx),
	)
	defer AwaitConnectionManagerDone(conn)
	defer conn.Close()

	// connection is reported up by events
	if !ConditionWait(ctx, chCounters.Up.NotZero, DefaultPoll) {
		t.Fatal("timeout waiting for connection reported UP")
	}
	// UP by internal status
	if !conn.AwaitStatus(true, DefaultPoll.Timeout) {
		t.Fatal("timeout waiting for connection to be ready")
	}
	// managed
	if !conn.AwaitManager(true, DefaultPoll.Timeout) {
		t.Fatal("connection should be managed")
	}
	// and not blocked
	if conn.blocked.Locked() {
		t.Fatal("connection should not be blocked")
	}

	// we also have safe concurent acces to amqp connection
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		safeBaseConn := conn.Connection()
		super := safeBaseConn.Super()
		for range 20 {
			// strange: no race reported even w/out.
			// Is amqp.Connection concurrency safe ?
			safeBaseConn.Lock()
			closed := super.IsClosed()
			safeBaseConn.Unlock()
			if closed {
				t.Error("Connection should not be closed yet", conn.opt.name)
			}
		}
	}()
	for range 20 {
		closed := conn.IsClosed()
		if closed {
			t.Error("Connection should not be closed yet", conn.opt.name)
		}
	}
	wg.Wait()
	// safe access passed

	conn.Close()
	if !ConditionWait(ctx, chCounters.Down.NotZero, ShortPoll) {
		t.Error("timeout waiting for connection to be down")
	}
	if !ConditionWait(ctx, chCounters.Closed.NotZero, ShortPoll) {
		t.Error("timeout waiting for connection to be closed")
	}

	// finally test we got all desired callback.
	if upCallbackCounter.Value() != 1 {
		t.Errorf("upCallback expected %v, got %v", 1, upCallbackCounter.Value())
	}
	if downCallbackCounter.Value() != 1 {
		t.Errorf("downCallback expected %v, got %v", 1, downCallbackCounter.Value())
	}
	// this is called at least once during the initial connection,
	// and then after each 'EventCannotEstablish' (e.g. rabbitMQ service was not available)
	// ... but we skipped those.
	if recoveringCallbackCounter.Value() != 1 {
		t.Errorf("recoveringCallback expected %v, got %v", 1, recoveringCallbackCounter.Value())
	}

}

func ReattemptingDenied(name string, retry int) bool {
	recoveringCallbackCounter.Add(1)
	return retry <= 3 // want struggling for a while
}

func TestConnectionDenyRecovery(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	downCallbackCounter.Reset()
	upCallbackCounter.Reset()
	recoveringCallbackCounter.Reset()

	delayer := NewDefaultDelayer()

	conn := NewConnection(
		CONN_ADDR_RMQ_REJECT_PWD,
		amqp.Config{},
		WithConnectionOptionName("conn.deny.recovery"),
		WithConnectionOptionDown(connDownCB),
		WithConnectionOptionUp(connUpCB),
		WithConnectionOptionRecovering(ReattemptingDenied),
		WithConnectionOptionDelay(delayer),
		WithConnectionOptionContext(ctx),
	)
	defer AwaitConnectionManagerDone(conn)
	defer conn.Close()

	if !ConditionWait(ctx, recoveringCallbackCounter.Greater(3), LongPoll) {
		t.Fatal("timeout waiting for final recovery attempt")
	}

	if !conn.IsClosed() {
		t.Error("connection should be initially closed")
	}

	// it never went up
	if upCallbackCounter.Value() != 0 {
		t.Errorf("upCallback expected %v, got %v", 0, upCallbackCounter.Value())
	}
	// it never transitioned down (from up)
	if downCallbackCounter.Value() != 0 {
		t.Errorf("downCallback expected %v, got %v", 0, downCallbackCounter.Value())
	}
	if !conn.IsClosed() {
		t.Error("connection should be finally closed")
	}
	// base connection does not exists
	baseConn := conn.Connection()
	if baseConn.IsSet() {
		t.Error("connection should not be set")
	}
	// can close several times w/out any repercussions
	conn.Close()
	conn.Close()
	conn.Close()
}

func ReattemptingCancelsContext(cancel context.CancelFunc) CallbackWhenRecovering {
	return func(name string, retry int) bool {
		cancel()
		recoveringCallbackCounter.Add(1)
		return true
	}
}

func TestConnectionDelayerCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ctx_conditions := context.Background() // since we're force canceling ctx

	downCallbackCounter.Reset()
	upCallbackCounter.Reset()
	recoveringCallbackCounter.Reset()

	conn := NewConnection(
		CONN_ADDR_RMQ_REJECT_PWD,
		amqp.Config{},
		WithConnectionOptionName("conn.delayer.cancelled"),
		WithConnectionOptionDown(connDownCB),
		WithConnectionOptionUp(connUpCB),
		WithConnectionOptionRecovering(ReattemptingCancelsContext(cancel)),
		WithConnectionOptionContext(ctx),
	)
	defer AwaitConnectionManagerDone(conn)
	defer conn.Close()

	// await connection which should have raised a series of events
	if !ConditionWait(ctx_conditions, recoveringCallbackCounter.NotZero, LongPoll) {
		t.Fatal("timeout waiting for connection to recover")
	}

	// it never transitioned up
	if upCallbackCounter.Value() != 0 {
		t.Errorf("downCaupCallbackCounterllback expected %v, got %v", 0, upCallbackCounter.Value())
	}

	if !ConditionWait(ctx_conditions, conn.IsClosed, DefaultPoll) {
		t.Fatal("timeout waiting for connection to be shut-down")
	}
	if !ConditionWait(ctx_conditions, evtNot(conn.Connection().IsSet), DefaultPoll) {
		t.Fatal("timeout waiting for connection to reset")
	}

}

func TestConnectionCancelBeforeEstablishment(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	recoveringCallbackCounter.Reset()

	// rejected credentials keep the reconnect loop retrying; the connection is
	// never established, so cancellation must still terminate the manage goroutine.
	conn := NewConnection(
		CONN_ADDR_RMQ_REJECT_PWD, amqp.Config{},
		WithConnectionOptionName("conn.cancel.before.establishment"),
		WithConnectionOptionRecovering(connReconnectCB),
		WithConnectionOptionContext(ctx),
	)
	defer conn.Close()

	if !ConditionWait(ctx, recoveringCallbackCounter.NotZero, DefaultPoll) {
		t.Fatal("timeout waiting for the reconnect loop to start")
	}
	if conn.Connection().IsSet() {
		t.Fatal("connection should not have been established")
	}

	cancel()

	if !conn.AwaitManager(false, DefaultPoll.Timeout) {
		t.Fatal("manage goroutine did not exit after cancellation before establishment")
	}
}

func TestConnectionCloseContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	downCallbackCounter.Reset()
	upCallbackCounter.Reset()
	recoveringCallbackCounter.Reset()

	conn := NewConnection(
		CONN_ADDR_RMQ_LOCAL, amqp.Config{},
		WithConnectionOptionName("conn.ctx.close"),
		WithConnectionOptionDown(connDownCB),
		WithConnectionOptionUp(connUpCB),
		WithConnectionOptionRecovering(connReconnectCB),
		WithConnectionOptionContext(ctx),
	)
	defer AwaitConnectionManagerDone(conn)
	defer conn.Close()

	// another way of waiting for the connection to be ready
	for i := range 10 {
		if i == 10 {
			t.Fatal("timeout waiting for connection to be ready")
		}
		if !conn.IsClosed() {
			break
		}
		<-time.After(ShortPoll.Timeout)
	}
	if conn.IsClosed() {
		t.Fatal("connection should now be open")
	}
	// kill connection handler's context
	cancel()
	<-time.After(ShortPoll.Timeout)

	if !conn.IsClosed() {
		t.Error("connection should now be closed")
	}
	// can close several times w/out any repercussions
	if err := conn.Close(); err != nil {
		t.Errorf("Connection closing.1 failed with = %v", err)
	}
	if err := conn.Close(); err != nil {
		t.Errorf("Connection closing.2 failed with = %v", err)
	}
	if err := conn.Close(); err != nil {
		t.Errorf("Connection closing.3 failed with = %v", err)
	}

	baseConn := conn.Connection()
	if baseConn.IsSet() {
		t.Error("connection should not be set")
	}

	if upCallbackCounter.Value() != 1 {
		t.Errorf("upCallback expected %v, got %v", 1, upCallbackCounter.Value())
	}
	// ctx cancel provides abrupt shutdown: no down/close events (or callback)
	if downCallbackCounter.Value() != 0 {
		t.Errorf("downCallback expected %v, got %v", 0, downCallbackCounter.Value())
	}
	// there must be at least one initial attempt
	if recoveringCallbackCounter.Value() == 0 {
		t.Errorf("recoveringCallback expected some")
	}
}

func TestConnectionCredentialProvider(t *testing.T) {
	connStatusChan := make(chan Event, 32)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	pwdCallbackCounter.Reset()

	chCounters := &EventCounters{
		Up:     &SafeCounter{},
		Down:   &SafeCounter{},
		Closed: &SafeCounter{},
	}
	go procStatusEvents(ctx, connStatusChan, chCounters, nil)

	goodPwd := pwdProvider{
		Value: "guest",
	}

	// inital PWD is bad but provider takes over during re-attemting
	conn := NewConnection(
		CONN_ADDR_RMQ_REJECT_PWD,
		amqp.Config{},
		WithConnectionOptionName("conn.credentials"),
		WithConnectionOptionPassword(goodPwd),
		WithConnectionOptionNotification(connStatusChan),
		WithConnectionOptionContext(ctx),
	)
	defer AwaitConnectionManagerDone(conn)
	defer conn.Close()

	// connection is up
	if !ConditionWait(ctx, chCounters.Up.NotZero, DefaultPoll) {
		t.Fatal("timeout waiting for connection to be ready")
	}

	// test it was called indeed.
	// could be several times since RMQ server could take a while to initialize
	if pwdCallbackCounter.Value() == 0 {
		t.Errorf("pwdCallback expected %v, got %v", 1, pwdCallbackCounter.Value())
	}
}
func TestConnectionRecoveryNotifier(t *testing.T) {
	connStatusChan := make(chan Event, 32)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	chCounters := &EventCounters{
		Up:     &SafeCounter{},
		Down:   &SafeCounter{},
		Closed: &SafeCounter{},
	}
	go procStatusEvents(ctx, connStatusChan, chCounters, nil)

	conn := NewConnection(
		CONN_ADDR_RMQ_LOCAL, amqp.Config{},
		WithConnectionOptionName("conn.recovery.notice"),
		WithConnectionOptionDown(connDownCB),
		WithConnectionOptionUp(connUpCB),
		WithConnectionOptionRecovering(connReconnectCB),
		WithConnectionOptionNotification(connStatusChan),
		WithConnectionOptionContext(ctx),
	)
	defer AwaitConnectionManagerDone(conn)
	defer conn.Close()

	// Wait for the initial connection to be established
	if !ConditionWait(ctx, chCounters.Up.NotZero, DefaultPoll) {
		t.Fatal("timeout waiting for connection to be ready")
	}

	if err := rmqc.killConnections(conn.opt.name); err != nil {
		t.Error(err)
	}
	tConnectionKill := time.Now()

	// Wait for the connection to be down
	if !ConditionWait(ctx, chCounters.Down.NotZero, ShortPoll) {
		t.Error("timeout waiting for connection to be down")
	}
	log.Println("INFO: channel probed for DOWN after", time.Since(tConnectionKill))

	if !conn.AwaitStatus(true, LongPoll.Timeout) {
		t.Fatal("timeout waiting for connection to recover")
	}
	log.Println("INFO: channel probed for UP after", time.Since(tConnectionKill))
}

const unitConnectionName = "conn.unit"

func unitConnection(notifier chan Event) *Connection {
	return &Connection{
		opt: ConnectionOptions{
			ctx:       context.Background(),
			cancelCtx: func() {},
			delayer:   zeroDelay{},
			name:      unitConnectionName,
			notifier:  notifier,
		},
		connected: latch.NewLatch(false, unitConnectionName),
		managed:   latch.NewLatch(false, unitConnectionName),
		blocked:   latch.NewLatch(false, unitConnectionName),
	}
}

func TestConnectionSafeWrappersWithoutBase(t *testing.T) {
	conn := unitConnection(make(chan Event, 4))

	if !conn.IsClosed() {
		t.Error("IsClosed() should be true without a base connection")
	}
	if conn.IsBlocked() {
		t.Error("IsBlocked() should be false on a fresh connection")
	}

	ch, err := conn.Channel()
	if ch != nil || !errors.Is(err, amqp.ErrClosed) {
		t.Errorf("Channel() = (%v, %v), want (nil, %v)", ch, err, amqp.ErrClosed)
	}

	if err := conn.Close(); err != nil {
		t.Fatalf("first Close() = %v, want nil", err)
	}
	if err := conn.Close(); err != nil {
		t.Fatalf("second Close() = %v, want nil", err)
	}
	if !conn.closing.Load() {
		t.Error("Close() should record that the close was requested on this side")
	}
}

func TestConnectionNotificationChannelsWithoutBase(t *testing.T) {
	conn := &Connection{}

	closed, blocked, err := conn.notificationChannels()
	if closed != nil || blocked != nil {
		t.Errorf("notificationChannels() = (%v, %v), want (nil, nil)", closed, blocked)
	}
	if err == nil {
		t.Error("notificationChannels() should fail without a base connection")
	}
}

func TestConnectionSetFlow(t *testing.T) {
	notifier := make(chan Event, 4)
	conn := unitConnection(notifier)

	conn.setFlow(amqp.Blocking{Active: true, Reason: "memory alarm"})
	event := <-notifier
	if event.Kind != EventBlocked {
		t.Errorf("event = %v, want %v", event.Kind, EventBlocked)
	}
	if !event.Err.IsSet() || event.Err.Error() != "memory alarm" {
		t.Errorf("event error = %q, want %q", event.Err.Error(), "memory alarm")
	}
	if !conn.IsBlocked() {
		t.Error("setFlow(active) should block the connection")
	}

	conn.setFlow(amqp.Blocking{Active: false})
	event = <-notifier
	if event.Kind != EventUnBlocked {
		t.Errorf("event = %v, want %v", event.Kind, EventUnBlocked)
	}
	if conn.IsBlocked() {
		t.Error("setFlow(inactive) should unblock the connection")
	}
}

func TestConnectionRecoverWithoutBroker(t *testing.T) {
	t.Run("down callback veto", func(t *testing.T) {
		notifier := make(chan Event, 8)
		conn := unitConnection(notifier)
		conn.opt.cbDown = func(string, OptionalError) bool { return false }

		if conn.recover(amqp.Config{}, SomeErrFromString("boom"), true) {
			t.Error("recover() should stop when the down callback vetoes")
		}
		if event := <-notifier; event.Kind != EventDown {
			t.Errorf("event = %v, want %v", event.Kind, EventDown)
		}
	})

	t.Run("graceful close requested here", func(t *testing.T) {
		notifier := make(chan Event, 8)
		conn := unitConnection(notifier)
		conn.closing.Store(true)

		if conn.recover(amqp.Config{}, OptionalError{}, false) {
			t.Error("recover() should stop on a graceful close")
		}
		if event := <-notifier; event.Kind != EventDown || event.Err.IsSet() {
			t.Errorf("down event = %+v, want an error-less EventDown", event)
		}
		if event := <-notifier; event.Kind != EventClosed {
			t.Errorf("event = %v, want %v", event.Kind, EventClosed)
		}
	})

	t.Run("unwatched close retries interruptibly", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		notifier := make(chan Event, 8)
		conn := unitConnection(notifier)
		conn.opt.ctx = ctx
		conn.opt.delayer = cancelOnDelay{cancel: cancel}

		if conn.recover(amqp.Config{}, OptionalError{}, false) {
			t.Error("recover() should stop when the retry pause is cancelled")
		}
		if event := <-notifier; event.Kind != EventDown || !event.Err.IsSet() {
			t.Errorf("down event = %+v, want EventDown with a synthetic error", event)
		}
	})
}
