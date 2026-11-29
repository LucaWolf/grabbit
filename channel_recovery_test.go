package grabbit

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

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
