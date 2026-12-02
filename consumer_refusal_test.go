package grabbit

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// TestConsumerExclusiveRefusalTerminates covers the reported scenario: a consumer
// created against a queue already held by an exclusive consumer is refused by the
// broker with 403 ACCESS_REFUSED.
//
// The contract verified here:
//   - the refusal is raised ([EventConsume]) and then declared terminal
//     ([EventUnrecoverable]) instead of being retried forever;
//   - the channel stops recovering (manage exits, IsClosed reports true, Close is
//     a no-op) — the refusal must not leak a goroutine or keep rebuilding channels;
//   - no retry storm follows the terminal event;
//   - the refusal is broker-side and transient: once the exclusive holder is gone
//     a new consumer on the same queue works, so the library state is not poisoned.
func TestConsumerExclusiveRefusalTerminates(t *testing.T) {
	for _, sharing := range []struct {
		name string
		same bool // beta on the same connection as alpha
	}{
		{"same-connection", true},
		{"other-connection", false},
	} {
		t.Run(sharing.name, func(t *testing.T) {
			testConsumerExclusiveRefusal(t, sharing.same)
		})
	}
}

func testConsumerExclusiveRefusal(t *testing.T, sameConnection bool) {
	t.Helper()

	const QueueName = "workload_consumer_exclusive_refusal"

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	statusCh := make(chan Event, 512)
	counters := &EventCounters{
		Down:          &SafeCounter{},
		Consume:       &SafeCounter{},
		Unrecoverable: &SafeCounter{},
		MsgReceived:   &SafeCounter{},
	}
	go procStatusEvents(ctx, statusCh, counters, nil)

	conn := NewConnection(
		CONN_ADDR_RMQ_LOCAL, amqp.Config{},
		WithConnectionOptionContext(ctx),
		WithConnectionOptionNotification(statusCh),
		WithConnectionOptionName("conn.consumer.excl.refusal"),
	)
	defer AwaitConnectionManagerDone(conn)
	defer conn.Close()

	if !conn.AwaitStatus(true, LongPoll.Timeout) {
		t.Fatal("connection not ready")
	}

	owner := NewChannel(conn,
		WithChannelOptionContext(ctx),
		WithChannelOptionName("chan.owner"),
	)
	defer owner.Close()
	if !owner.AwaitStatus(true, LongPoll.Timeout) {
		t.Fatal("owner channel not ready")
	}
	// the queue itself stays alive: only the *consumer* is exclusive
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
	// AwaitStatus only reports the channel; wait for the broker to actually
	// register the exclusive consume before beta competes for the queue.
	if !rmqc.awaitQueueConsumers(QueueName, 1, LongPoll) {
		t.Fatal("broker did not register the exclusive consumer")
	}

	betaConn := conn
	if !sameConnection {
		betaConn = NewConnection(
			CONN_ADDR_RMQ_LOCAL, amqp.Config{},
			WithConnectionOptionContext(ctx),
			WithConnectionOptionName("conn.consumer.excl.refusal.beta"),
		)
		defer AwaitConnectionManagerDone(betaConn)
		defer betaConn.Close()
		if !betaConn.AwaitStatus(true, LongPoll.Timeout) {
			t.Fatal("beta connection not ready")
		}
	}

	betaOpt := DefaultConsumerOptions()
	betaOpt.WithQueue(QueueName).WithName("beta-tag")
	beta := NewConsumer(betaConn, betaOpt,
		WithChannelOptionContext(ctx),
		WithChannelOptionNotification(statusCh),
		WithChannelOptionName("consumer.beta"))
	defer beta.Close()

	if !ConditionWait(ctx, evtAll(counters.Consume.NotZero, counters.Unrecoverable.NotZero), LongPoll) {
		t.Fatalf("expected a terminal consume refusal, got consume=%d unrecoverable=%d",
			counters.Consume.Value(), counters.Unrecoverable.Value())
	}

	// terminal: the managing goroutine is gone and the channel is closed, so
	// nothing keeps rebuilding a channel for a request that cannot succeed.
	if !beta.AwaitManager(false, LongPoll.Timeout) {
		t.Error("beta manager should have stopped after the refusal")
	}
	if !beta.Channel().IsClosed() {
		t.Error("beta channel should be closed after the refusal")
	}
	if beta.AwaitStatus(true, time.Second) {
		t.Error("beta should stay down after the refusal")
	}
	if err := beta.Close(); err != nil {
		t.Errorf("beta close should be a clean no-op, got %v", err)
	}

	// exactly one attempt: the refusal must not be retried
	consumeCount := counters.Consume.Value()
	downCount := counters.Down.Value()
	<-time.After(1500 * time.Millisecond)
	if got := counters.Consume.Value(); got != consumeCount {
		t.Errorf("consume refusal was retried: %d -> %d attempts", consumeCount, got)
	}
	if got := counters.Down.Value(); got != downCount {
		t.Errorf("channel recovery was retried after a terminal refusal: %d -> %d downs", downCount, got)
	}

	// the exclusive holder leaves: the same queue must accept a fresh consumer
	if err := alpha.Cancel(); err != nil {
		t.Logf("alpha cancel: %v", err)
	}
	var amqpErr *amqp.Error
	if err := alpha.Close(); err != nil && !errors.Is(err, amqp.ErrClosed) && !errors.As(err, &amqpErr) {
		t.Errorf("alpha close: %v", err)
	}
	// the cancellation is asynchronous on the broker; wait until the managed
	// view shows no consumer left before proving a replacement is accepted.
	if !rmqc.awaitQueueConsumers(QueueName, 0, LongPoll) {
		t.Fatal("queue still has consumers after the exclusive holder left")
	}

	gammaConn := NewConnection(
		CONN_ADDR_RMQ_LOCAL, amqp.Config{},
		WithConnectionOptionContext(ctx),
		WithConnectionOptionName("conn.consumer.gamma"),
	)
	defer AwaitConnectionManagerDone(gammaConn)
	defer gammaConn.Close()
	if !gammaConn.AwaitStatus(true, LongPoll.Timeout) {
		t.Fatal("gamma connection not ready")
	}

	gammaOpt := DefaultConsumerOptions()
	gammaOpt.WithQueue(QueueName).WithName("gamma-tag").WithAutoAck(true)
	gamma := NewConsumer(gammaConn, gammaOpt,
		WithChannelOptionContext(ctx),
		WithChannelOptionNotification(statusCh),
		WithChannelOptionName("consumer.gamma"))
	defer gamma.Close()

	if !gamma.AwaitStatus(true, LongPoll.Timeout) {
		t.Fatal("a consumer should be accepted again once the exclusive holder is gone")
	}

	if err := owner.Publish("", QueueName, false, false, amqp.Publishing{Body: []byte("after-refusal")}); err != nil {
		t.Fatalf("publish: %v", err)
	}
	// alpha and beta are gone, so the only possible receiver is gamma
	if !ConditionWait(ctx, counters.MsgReceived.NotZero, LongPoll) {
		t.Error("the replacement consumer did not receive the message")
	}
}

// TestConsumeRefusalEventCarriesBrokerError ensures the terminal event keeps the
// broker's wording, which is what an operator needs to diagnose the refusal.
func TestConsumeRefusalEventCarriesBrokerError(t *testing.T) {
	const QueueName = "workload_consumer_exclusive_refusal_events"

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	statusCh := make(chan Event, 256)
	conn := NewConnection(
		CONN_ADDR_RMQ_LOCAL, amqp.Config{},
		WithConnectionOptionContext(ctx),
		WithConnectionOptionNotification(statusCh),
		WithConnectionOptionName("conn.consumer.excl.events"),
	)
	defer AwaitConnectionManagerDone(conn)
	defer conn.Close()
	if !conn.AwaitStatus(true, LongPoll.Timeout) {
		t.Fatal("connection not ready")
	}

	owner := NewChannel(conn,
		WithChannelOptionContext(ctx),
		WithChannelOptionName("chan.owner.events"),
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
	alpha := NewConsumer(conn, alphaOpt, WithChannelOptionContext(ctx))
	defer alpha.Close()
	if !alpha.AwaitStatus(true, LongPoll.Timeout) {
		t.Fatal("exclusive consumer not ready")
	}
	if !rmqc.awaitQueueConsumers(QueueName, 1, LongPoll) {
		t.Fatal("broker did not register the exclusive consumer")
	}

	betaOpt := DefaultConsumerOptions()
	betaOpt.WithQueue(QueueName).WithName("beta-tag")
	beta := NewConsumer(conn, betaOpt,
		WithChannelOptionContext(ctx),
		WithChannelOptionNotification(statusCh),
		WithChannelOptionName("consumer.beta.events"))
	defer beta.Close()

	terminal := waitForEvent(ctx, statusCh, EventUnrecoverable, LongPoll)
	if terminal == nil {
		t.Fatal("no terminal refusal event observed")
	}
	if terminal.SourceName != "consumer.beta.events" {
		t.Errorf("terminal event source = %q, want consumer.beta.events", terminal.SourceName)
	}
	if !terminal.Err.IsSet() {
		t.Fatal("terminal event should carry the broker error")
	}
	if !strings.Contains(terminal.Err.Error(), "in exclusive use") {
		t.Errorf("terminal event error = %q, want the broker's exclusive-use wording", terminal.Err)
	}
}

// waitForEvent drains events until one of the requested kind arrives or the
// polling policy expires.
func waitForEvent(ctx context.Context, events chan Event, kind EventType, poll EvtPollingPolicy) *Event {
	deadline := time.After(poll.Timeout)
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-deadline:
			return nil
		case event := <-events:
			if event.Kind == kind {
				return &event
			}
		}
	}
}
