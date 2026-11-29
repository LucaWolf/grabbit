package grabbit

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// The install window is the span between a recovered base object being put in
// place and its close notifier being registered: Connection.recover's rebase
// sequence ends with rebase -> set -> EventUp -> WithConnectionOptionUp, the
// channel's adds makeTopology before refreshNotifiers, and only then does
// NotifyClose run. A link that dies inside that span is already shut down when
// the notifier is registered, so amqp091-go hands back a closed receiver with no
// error — indistinguishable from a close requested through Close() unless the
// library keeps track of who asked (ADR-0010).
//
// These tests force that interleaving with the dial hook and a blocking Up
// callback (both public surface), so no broker timing or broker-specific error
// is involved: the second link is killed while its install window is held open.

// windowProbeConn records the end of the AMQP handshake and the driver's
// teardown of the socket, which is what makes the next step deterministic.
type windowProbeConn struct {
	net.Conn
	handshakeOnce sync.Once
	closeOnce     sync.Once
	handshake     chan struct{} // closed when the handshake deadline is cleared
	closed        chan struct{} // closed when the driver shuts the socket down
}

// SetDeadline with a zero time marks the end of the handshake: amqp091-go clears
// the deadline it set for the handshake once the connection is open.
func (c *windowProbeConn) SetDeadline(t time.Time) error {
	if t.IsZero() {
		c.handshakeOnce.Do(func() { close(c.handshake) })
	}

	return c.Conn.SetDeadline(t)
}

func (c *windowProbeConn) Close() error {
	c.closeOnce.Do(func() { close(c.closed) })

	return c.Conn.Close()
}

// windowDialer hands every accepted socket to the test, so a link can be killed
// at a chosen moment, and counts the dials.
func windowDialer() (func(network, addr string) (net.Conn, error), chan *windowProbeConn, *atomic.Int32) {
	conns := make(chan *windowProbeConn, 16)
	var dials atomic.Int32

	dial := func(network, addr string) (net.Conn, error) {
		raw, err := net.DialTimeout(network, addr, 5*time.Second)
		if err != nil {
			return nil, err
		}
		_ = raw.SetDeadline(time.Now().Add(5 * time.Second))

		probe := &windowProbeConn{
			Conn:      raw,
			handshake: make(chan struct{}),
			closed:    make(chan struct{}),
		}
		dials.Add(1)
		conns <- probe

		return probe, nil
	}

	return dial, conns, &dials
}

// awaitSignal waits for one of the probe signals, failing the test on timeout.
func awaitSignal(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()

	select {
	case <-ch:
	case <-time.After(LongPoll.Timeout):
		t.Fatalf("timed out waiting for %s", what)
	}
}

func awaitProbe(t *testing.T, conns chan *windowProbeConn, what string) *windowProbeConn {
	t.Helper()

	select {
	case c := <-conns:
		return c
	case <-time.After(LongPoll.Timeout):
		t.Fatalf("timed out waiting for %s", what)
	}

	return nil
}

// eventCollector retains the events it reads, so a test can assert on their
// payload (the EventCounters helpers only count).
type eventCollector struct {
	mu     sync.Mutex
	events []Event
}

func collectEvents(ctx context.Context, ch chan Event) *eventCollector {
	collector := &eventCollector{}
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case evt := <-ch:
				collector.mu.Lock()
				collector.events = append(collector.events, evt)
				collector.mu.Unlock()
			}
		}
	}()

	return collector
}

func (c *eventCollector) snapshot() []Event {
	c.mu.Lock()
	defer c.mu.Unlock()

	return append([]Event(nil), c.events...)
}

// countKind returns how many events of the given kind were seen for one source,
// and how many of those carried an error.
func (c *eventCollector) countKind(kind EventType, name string) (int, int) {
	total, withErr := 0, 0
	for _, evt := range c.snapshot() {
		if evt.Kind != kind || evt.SourceName != name {
			continue
		}
		total++
		if evt.Err.IsSet() {
			withErr++
		}
	}

	return total, withErr
}

// TestConnectionCloseIsNotReportedAsChannelFailure pins the other half of
// ADR-0010: a close requested on this side stays graceful. Closing a connection
// broadcasts an error-less close to every channel, so a recovery rule that
// ignored who asked would turn every clean shutdown into a channel failure and a
// pointless rebase.
func TestConnectionCloseIsNotReportedAsChannelFailure(t *testing.T) {
	const QueueName = "workload_install_window_graceful"

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	statusCh := make(chan Event, 128)
	collector := collectEvents(ctx, statusCh)

	conn := NewConnection(CONN_ADDR_RMQ_LOCAL, amqp.Config{},
		WithConnectionOptionContext(ctx),
		WithConnectionOptionName("conn.close.graceful"),
	)
	defer AwaitConnectionManagerDone(conn)
	defer conn.Close()

	topology := []*TopologyOptions{{
		Name: QueueName, IsDestination: true, Declare: true, Durable: true,
	}}
	pub := NewPublisher(conn, DefaultPublisherOptions(),
		WithChannelOptionContext(ctx),
		WithChannelOptionName("pub.close.graceful"),
		WithChannelOptionNotification(statusCh),
		WithChannelOptionTopology(topology),
	)

	if !pub.AwaitStatus(true, LongPoll.Timeout) {
		t.Fatal("publisher not ready")
	}

	if err := conn.Close(); err != nil && err != amqp.ErrClosed {
		t.Logf("connection close surfaced: %v", err)
	}
	if !pub.AwaitManager(false, LongPoll.Timeout) {
		t.Fatal("publisher manager still running after the connection was closed")
	}
	// The collector drains asynchronously; the manager having exited makes the
	// count stable once the close event has arrived.
	if !ConditionWait(ctx, func() bool {
		down, _ := collector.countKind(EventDown, "pub.close.graceful")
		return down >= 1
	}, ShortPoll) {
		t.Fatal("publisher never reported going down")
	}

	down, downWithErr := collector.countKind(EventDown, "pub.close.graceful")
	if down != 1 {
		t.Errorf("expected exactly one Down event for the publisher, got %d", down)
	}
	if downWithErr != 0 {
		t.Error("a close requested on this side must be reported without an error")
	}
	if total, _ := collector.countKind(EventCannotEstablish, "pub.close.graceful"); total != 0 {
		t.Errorf("expected no rebase attempt on a requested close, got %d CannotEstablish events", total)
	}
}

// TestConnectionRecoversWhenClosedInInstallWindow is the connection twin of the
// reported go-rabbitmq race: a recovery link that dies between DialConfig and
// NotifyClose used to end the managing goroutine (the close notification carries
// no error), leaving every publish failing until the process restarted.
func TestConnectionRecoversWhenClosedInInstallWindow(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	dial, conns, dials := windowDialer()

	var armed atomic.Bool
	inWindow := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once

	conn := NewConnection(CONN_ADDR_RMQ_LOCAL, amqp.Config{Dial: dial},
		WithConnectionOptionContext(ctx),
		WithConnectionOptionName("conn.install.window"),
		WithConnectionOptionDelay(DefaultDelayer{Value: 100 * time.Millisecond, RetryCap: 7}),
		WithConnectionOptionNotification(make(chan Event, 128)),
		WithConnectionOptionUp(func(string) {
			// Only the recovery link is held: the initial one must go through.
			if armed.CompareAndSwap(true, false) {
				once.Do(func() { close(inWindow) })
				<-release
			}
		}),
	)
	defer AwaitConnectionManagerDone(conn)
	defer conn.Close()

	if !conn.AwaitStatus(true, LongPoll.Timeout) {
		t.Fatal("connection not ready")
	}
	first := awaitProbe(t, conns, "the initial link")

	// Break the link and hold the recovery link's install window open.
	armed.Store(true)
	_ = first.Conn.Close()

	second := awaitProbe(t, conns, "the recovery link")
	awaitSignal(t, second.handshake, "the recovery link handshake")
	awaitSignal(t, inWindow, "the Up callback of the recovery link")

	// Kill the recovery link inside the window, then let registration happen on
	// the dead connection: NotifyClose answers with an already closed receiver.
	_ = second.Conn.Close()
	awaitSignal(t, second.closed, "the driver tearing down the recovery link")
	close(release)

	// Only a third dial proves the loop survived; the connected latch flips up and
	// down around the registration itself, so it cannot be the signal here.
	if !ConditionWait(ctx, func() bool { return dials.Load() >= 3 }, LongVeryFrequentPoll) {
		t.Fatalf("no third dial (%d): the error-less close notification was taken for a graceful close",
			dials.Load())
	}
	if !conn.AwaitStatus(true, LongPoll.Timeout) {
		t.Fatal("connection did not come back up after the unwatched link died")
	}
}

// TestPublisherRecoversWhenClosedInInstallWindow covers the channel twin, whose
// window is wider because makeTopology runs inside it. A publisher installed just
// before the connection fails used to stay closed forever while the connection
// recovered, because its close notification carried no error either.
func TestPublisherRecoversWhenClosedInInstallWindow(t *testing.T) {
	const QueueName = "workload_install_window"

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	dial, conns, dials := windowDialer()

	conn := NewConnection(CONN_ADDR_RMQ_LOCAL, amqp.Config{Dial: dial},
		WithConnectionOptionContext(ctx),
		WithConnectionOptionName("conn.pub.install.window"),
		WithConnectionOptionDelay(DefaultDelayer{Value: 100 * time.Millisecond, RetryCap: 7}),
		WithConnectionOptionNotification(make(chan Event, 128)),
	)
	defer AwaitConnectionManagerDone(conn)
	defer conn.Close()

	var armed atomic.Bool
	inWindow := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once

	statusCh := make(chan Event, 128)
	counters := &EventCounters{Up: &SafeCounter{}}
	go procStatusEvents(ctx, statusCh, counters, nil)

	topology := []*TopologyOptions{{
		Name: QueueName, IsDestination: true, Declare: true, Durable: true,
	}}

	pub := NewPublisher(conn, DefaultPublisherOptions(),
		WithChannelOptionContext(ctx),
		WithChannelOptionName("pub.install.window"),
		WithChannelOptionNotification(statusCh),
		WithChannelOptionTopology(topology),
		WithChannelOptionUp(func(string) {
			// The channel's Up callback runs after the new base channel is set and
			// before its notifiers are refreshed, i.e. inside the install window.
			if armed.CompareAndSwap(true, false) {
				once.Do(func() { close(inWindow) })
				<-release
			}
		}),
	)
	defer func() {
		if !pub.AwaitManager(false, LongPoll.Timeout) {
			t.Log("WARNING: publisher manager still running")
		}
	}()
	defer pub.Close()

	if !pub.AwaitStatus(true, LongPoll.Timeout) {
		t.Fatal("publisher not ready")
	}
	first := awaitProbe(t, conns, "the initial link")

	// Break the connection: both the connection and the channel rebase. The
	// channel holds its install window on the second link.
	armed.Store(true)
	_ = first.Conn.Close()

	second := awaitProbe(t, conns, "the connection's recovery link")
	awaitSignal(t, second.handshake, "the recovery link handshake")
	awaitSignal(t, inWindow, "the channel Up callback of the recovery link")

	// The connection must survive this: only the channel's new base dies unwatched.
	_ = second.Conn.Close()
	awaitSignal(t, second.closed, "the driver tearing down the recovery link")
	close(release)

	// The channel is down from the first link's failure and stays down through the
	// install window. Up#1 is the initial channel, Up#2 the in-window rebase that
	// died; only the recovery this fix restores raises a third one (the connected
	// latch alone is not a usable signal: it unlocks around the dead registration).
	if !ConditionWait(ctx, counters.Up.Greater(2), LongVeryFrequentPoll) {
		t.Fatalf("publisher never came back up (%d Up events): the error-less close notification was taken for a graceful close",
			counters.Up.Value())
	}
	if err := pub.Publish(amqp.Publishing{Body: []byte("window")}); err != nil {
		t.Errorf("publish after recovery: %v", err)
	}
	if got := dials.Load(); got < 3 {
		t.Errorf("expected a third dial, got %d", got)
	}
}
