package grabbit

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	latch "github.com/LucaWolf/go-notifying-latch"
	amqp "github.com/rabbitmq/amqp091-go"
)

// TestConsumeRefused pins the classification of consume failures: only the
// channel-level refusals that repeating the identical request cannot fix stop
// recovery.
func TestConsumeRefused(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"access-refused-exclusive", &amqp.Error{Code: 403, Reason: "queue 'q' in vhost '/' in exclusive use"}, true},
		{"not-found", &amqp.Error{Code: 404, Reason: "no queue 'q' in vhost '/'"}, true},
		{"resource-locked", &amqp.Error{Code: 405, Reason: "queue 'q' in exclusive use"}, true},
		{"precondition-failed", &amqp.Error{Code: 406, Reason: "inequivalent arg"}, true},
		{"wrapped", fmt.Errorf("consume: %w", &amqp.Error{Code: 403, Reason: "exclusive use"}), true},
		{"channel-error", &amqp.Error{Code: 504, Reason: "channel/connection is not open"}, false},
		{"not-allowed", &amqp.Error{Code: 530, Reason: "not allowed"}, false},
		{"driver-closed", amqp.ErrClosed, false},
		{"transport", errors.New("connection reset by peer"), false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := consumeRefused(tt.err); got != tt.want {
				t.Errorf("consumeRefused(%v) = %v, want %v", tt.err, got, tt.want)
			}
		})
	}
}

// TestChannelCloseDuringRecoveryStopsManager guards the interruptibility of the
// channel's recovering branch. A consumer whose consume keeps failing rebuilds a
// channel per cycle; Close must end that loop instead of leaving the manage
// goroutine (and the broker channels it keeps opening) behind.
//
// The NoWait variant is used on purpose: it accepts the consume request without
// waiting for the broker's answer, so the refusal is delivered asynchronously
// through the close notifier and the loop stays on the recoverable path. That is
// exactly the state the context guards have to interrupt.
func TestChannelCloseDuringRecoveryStopsManager(t *testing.T) {
	const QueueName = "workload_channel_close_recovering"

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	statusCh := make(chan Event, 128)
	counters := &EventCounters{
		Up:   &SafeCounter{},
		Down: &SafeCounter{},
	}
	go procStatusEvents(ctx, statusCh, counters, nil)

	conn := NewConnection(
		CONN_ADDR_RMQ_LOCAL, amqp.Config{},
		WithConnectionOptionContext(ctx),
		WithConnectionOptionNotification(statusCh),
		WithConnectionOptionName("conn.channel.close.recovering"),
	)
	defer AwaitConnectionManagerDone(conn)
	defer conn.Close()

	if !conn.AwaitStatus(true, LongPoll.Timeout) {
		t.Fatal("connection not ready")
	}

	// queue owner: keeps the queue alive while the exclusive consumer holds it
	owner := NewChannel(conn,
		WithChannelOptionContext(ctx),
		WithChannelOptionName("chan.owner"),
	)
	defer owner.Close()
	if !owner.AwaitStatus(true, LongPoll.Timeout) {
		t.Fatal("owner channel not ready")
	}
	if _, err := owner.QueueDeclare(QueueName, false, false, false, false, nil); err != nil {
		t.Fatalf("queue declare: %v", err)
	}
	defer owner.QueueDelete(QueueName, false, false, true)

	alphaOpt := DefaultConsumerOptions()
	alphaOpt.WithQueue(QueueName).WithExclusive(true).WithName("alpha-tag")
	alpha := NewConsumer(conn, alphaOpt,
		WithChannelOptionContext(ctx),
		WithChannelOptionName("consumer.alpha"))
	defer alpha.Close()
	if !alpha.AwaitStatus(true, LongPoll.Timeout) {
		t.Fatal("exclusive consumer not ready")
	}
	if !rmqc.awaitQueueConsumers(QueueName, 1, LongPoll) {
		t.Fatal("broker did not register the exclusive consumer")
	}

	// beta uses noWait so the refusal stays on the recoverable path
	betaOpt := DefaultConsumerOptions()
	betaOpt.WithQueue(QueueName).WithName("beta-tag").WithNoWait(true)
	beta := NewConsumer(conn, betaOpt,
		WithChannelOptionContext(ctx),
		WithChannelOptionNotification(statusCh),
		WithChannelOptionName("consumer.beta"))

	if !ConditionWait(ctx, counters.Down.NotZero, LongPoll) {
		t.Fatal("beta should have been refused by the broker")
	}

	// let the recovery loop turn over at least once: the base channel is rebuilt
	// on every pass, which is what Close has to interrupt.
	<-time.After(1 * time.Second)

	// Close may surface the channel's last broker error (the refusal can cross
	// with the close hand-shake); what matters is that it terminates the loop.
	if err := beta.Close(); err != nil && !errors.Is(err, amqp.ErrClosed) {
		t.Logf("beta close surfaced: %v", err)
	}
	if !beta.AwaitManager(false, LongPoll.Timeout) {
		t.Error("beta manager still running after Close")
	}
	if !beta.Channel().IsClosed() {
		t.Error("beta channel should report closed after Close")
	}
}

func TestChannelPauseRaisesFlowEvents(t *testing.T) {
	notifier := make(chan Event, 4)
	ch := unitChannel(notifier)

	// pause(true) means active traffic: the latch is open and the unblocked
	// event is raised. pause(false) means the server suspended the channel.
	ch.pause(true)
	event := <-notifier
	if event.Kind != EventUnBlocked {
		t.Errorf("pause(true) event = %v, want %v", event.Kind, EventUnBlocked)
	}
	if event.SourceName != unitChannelName {
		t.Errorf("event source = %q, want %q", event.SourceName, unitChannelName)
	}
	if ch.IsPaused() {
		t.Error("pause(true) should leave the paused latch open")
	}

	ch.pause(false)
	event = <-notifier
	if event.Kind != EventBlocked {
		t.Errorf("pause(false) event = %v, want %v", event.Kind, EventBlocked)
	}
	if !ch.IsPaused() {
		t.Error("pause(false) should lock the paused latch")
	}
}

func TestChannelRecoverWithoutBroker(t *testing.T) {
	t.Run("down callback veto", func(t *testing.T) {
		notifier := make(chan Event, 8)
		ch := unitChannel(notifier)
		ch.opt.cbDown = func(string, OptionalError) bool { return false }

		if ch.recover(SomeErrFromString("boom"), true, false) {
			t.Error("recover() should stop when the down callback vetoes")
		}
		if event := <-notifier; event.Kind != EventDown {
			t.Errorf("event = %v, want %v", event.Kind, EventDown)
		}
	})

	t.Run("graceful close requested here", func(t *testing.T) {
		notifier := make(chan Event, 8)
		ch := unitChannel(notifier)
		ch.closing.Store(true)

		if ch.recover(OptionalError{}, false, false) {
			t.Error("recover() should stop on a graceful close")
		}
		if event := <-notifier; event.Kind != EventDown || event.Err.IsSet() {
			t.Errorf("down event = %+v, want an error-less EventDown", event)
		}
		if event := <-notifier; event.Kind != EventClosed {
			t.Errorf("event = %v, want %v", event.Kind, EventClosed)
		}
	})

	t.Run("refused consume is terminal", func(t *testing.T) {
		notifier := make(chan Event, 8)
		ch := unitChannel(notifier)

		err := SomeErrFromError(&amqp.Error{Code: codeAccessRefused, Reason: "exclusive use"}, true)
		if ch.recover(err, true, true) {
			t.Error("recover() should stop on a refused consume")
		}
		if event := <-notifier; event.Kind != EventDown {
			t.Errorf("event = %v, want %v", event.Kind, EventDown)
		}
		if event := <-notifier; event.Kind != EventUnrecoverable {
			t.Errorf("event = %v, want %v", event.Kind, EventUnrecoverable)
		}
	})

	t.Run("unwatched close retries interruptibly", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		notifier := make(chan Event, 8)
		ch := unitChannel(notifier)
		ch.opt.ctx = ctx
		ch.opt.delayer = cancelOnDelay{cancel: cancel}

		if ch.recover(OptionalError{}, false, false) {
			t.Error("recover() should stop when the retry pause is cancelled")
		}
		if event := <-notifier; event.Kind != EventDown || !event.Err.IsSet() {
			t.Errorf("down event = %+v, want EventDown with a synthetic error", event)
		}
	})
}

func TestChannelReconnectLoopStopsOnCallback(t *testing.T) {
	ch := unitChannel(make(chan Event, 4))
	ch.opt.cbReconnect = func(string, int) bool { return false }

	if ch.reconnectLoop() {
		t.Error("reconnectLoop() should stop when the recovering callback vetoes")
	}
}

func TestChannelRebaseReportsConnectionTimeout(t *testing.T) {
	notifier := make(chan Event, 4)
	ch := unitChannel(notifier)
	ch.conn = &Connection{
		opt:       ConnectionOptions{ctx: context.Background(), name: unitConnectionName},
		connected: latch.NewLatch(true, unitConnectionName),
	}

	if ch.rebase(1) {
		t.Error("rebase() should fail when the connection never comes up")
	}
	if event := <-notifier; event.Kind != EventCannotEstablish || !event.Err.IsSet() {
		t.Errorf("event = %+v, want a failed %v", event, EventCannotEstablish)
	}
}

func TestChannelMakeTopologyWithoutConnection(t *testing.T) {
	notifier := make(chan Event, 4)
	ch := unitChannel(notifier)
	ch.conn = &Connection{}

	ch.makeTopology()

	if event := <-notifier; event.Kind != EventCannotEstablish || !event.Err.IsSet() {
		t.Errorf("event = %+v, want a failed %v", event, EventCannotEstablish)
	}
}
