package grabbit

import (
	"context"
	"errors"
	"fmt"
	"log"
	"reflect"
	"testing"
	"time"

	trace "github.com/LucaWolf/grabbit/internal/traceutils"

	amqp "github.com/rabbitmq/amqp091-go"
)

// RegisterSlice simulates the messages processing by validating (skipping) the duplicates
// and spending some work load time
func RegisterSlice(messages []DeliveryData, registry *SafeRegisterMap, source string) {
	for _, msg := range messages {
		if msg.Redelivered {
			if origin, has := registry.Has(string(msg.Body)); has {
				// log.Printf(
				// 	"[DUPLICATE] [%s] from [%s] first by [%s]\n",
				// 	string(msg.Body),
				// 	source,
				// 	origin,
				// )
				_ = origin
				continue
			}
		}
		registry.Set(string(msg.Body), source)
	}
	// simulate realisting processing load
	<-time.After(10 * time.Millisecond)
}

// msgSequential returns true if messages are sequential (same QoS batch)
// func msgSequential(messages []DeliveryData, name string) bool {
// 	for i := 1; i < len(messages); i++ {
// 		if messages[i].DeliveryTag != messages[i-1].DeliveryTag+1 {
// 			fmt.Println(
// 				" --- unordered registered range from",
// 				string(messages[0].Body),
// 				string(messages[len(messages)-1].Body),
// 				name,
// 			)
// 			return false
// 		}
// 	}
// 	return true
// }

func MsgHandlerBulk(r *SafeRand, registry *SafeRegisterMap) CallbackProcessMessages {
	return func(props *DeliveriesProperties, messages []DeliveryData, mustAck bool, ch *Channel) {
		const FULL_BATCH_ACK_THRESHOLD = 10

		if !mustAck {
			log.Println(ch.Name(), "ACK disabled, flush during recovering", len(messages))
			log.Println(string(messages[0].Body), "->", string(messages[len(messages)-1].Body))
			return
		}

		idxPivot := 2 * len(messages) / 3
		idxLast := len(messages) - 1
		pivotDeliveryTag := messages[idxPivot].DeliveryTag
		lastDeliveryTag := messages[idxLast].DeliveryTag
		tag, version := ch.connected.Details()
		taggedSource := fmt.Sprintf("%s_%04d", tag, version)

		// Is it possible the client has successful ACK state but server not?
		// Duplicate deliveries have been obeserved after link cut-off/recovery.
		// Adress by testing ch.AwaitStatus(false, timer) -- degrades app side throughput, or
		// deduplicate at worker side, like RegisterSlice does
		if len(messages) < FULL_BATCH_ACK_THRESHOLD {
			// msgSequential(messages, ch.Name())
			if err := ch.Ack(lastDeliveryTag, true); err == nil &&
				!ch.IsClosed() {
				RegisterSlice(messages, registry, taggedSource)
			}
		} else {
			// select one of the halves for Ack-ing and re-enqueue the other
			if r.Int()%2 == 0 {
				// msgSequential(messages[:idxPivot+1], ch.Name())
				if ch.Ack(pivotDeliveryTag, true) == nil &&
					ch.Nack(lastDeliveryTag, true, true) == nil &&
					!ch.IsClosed() {
					RegisterSlice(messages[:idxPivot+1], registry, taggedSource)
				}
			} else {
				// msgSequential(messages[idxPivot+1:], ch.Name())
				if ch.Nack(pivotDeliveryTag, true, true) == nil &&
					ch.Ack(lastDeliveryTag, true) == nil &&
					!ch.IsClosed() {
					RegisterSlice(messages[idxPivot+1:], registry, taggedSource)
				}
			}
		}

	}
}

func MsgHandlerQoS(
	countQos, countAck *SafeCounter,
	expectedQoS int,
) CallbackProcessMessages {
	return func(props *DeliveriesProperties, messages []DeliveryData, mustAck bool, ch *Channel) {
		if len(messages) == expectedQoS {
			countQos.Add(1)
		}
		if mustAck {
			idxLast := len(messages) - 1
			lastDeliveryTag := messages[idxLast].DeliveryTag
			ch.Ack(lastDeliveryTag, true)
			countAck.Add(1)
		}
	}
}

// MsgHandlerSlow is the slow-record variant of the per-record callback: it
// counts invocations, spends delay in user code, and leaves settlement to the
// library. It is used by the concurrent recovery and shutdown scenarios.
func MsgHandlerSlow(count *SafeCounter, delay time.Duration) CallbackProcessRecord {
	return func(props *DeliveriesProperties, message DeliveryData) RecordOutcome {
		count.Add(1)
		<-time.After(delay)
		return RecordAck
	}
}

// TestBatchConsumer evaluates if several processing repeats over a broken connection
// successfully reads all messages, eventually. For this scenario, large batches are split into two parts: one ACKed
// and the other rejected, randomly selected for ACK-ing. Over several attempts,
// the batch size is reduced sufficiently (ref.FULL_BATCH_ACK_THRESHOLD) for the whole batch to be ACKed.
func TestBatchConsumer(t *testing.T) {
	QueueName := "workload_consumer_batch"
	const MSG_COUNT = 2345
	chCapacity := 2 * MSG_COUNT / 3
	statusCh := make(chan Event, chCapacity)

	ctxMaster, ctxCancel := context.WithCancel(context.TODO())
	defer ctxCancel() // 'goleak' would complain w/out final clean-up

	chCounters := &EventCounters{
		Up:            &SafeCounter{},
		DataExhausted: &SafeCounter{tag: EventDataExhausted.String(), dedupe: true},
		MsgPublished:  &SafeCounter{},
	}
	go procStatusEvents(ctxMaster, statusCh, chCounters, &recoveringCallbackCounter)

	conn := NewConnection(
		CONN_ADDR_RMQ_LOCAL, amqp.Config{},
		WithConnectionOptionContext(ctxMaster),
		WithConnectionOptionNotification(statusCh),
		WithConnectionOptionName("conn.consumer.batch"),
	)
	defer AwaitConnectionManagerDone(conn)
	defer conn.Close()

	// conn manager is up
	if !conn.AwaitManager(true, LongPoll.Timeout) {
		t.Fatalf("connection manager should be running")
	}
	// connection is up notice
	if !ConditionWait(ctxMaster, chCounters.Up.NotZero, DefaultPoll) {
		t.Fatal("timeout waiting for connection to be ready")
	}
	// connection is up internally
	if !conn.AwaitStatus(true, LongPoll.Timeout) {
		t.Fatalf("connection should have gone initially UP")
	}

	// massive publishing causes a lot of events.
	opt := DefaultPublisherOptions()
	opt.WithKey(QueueName).WithContext(ctxMaster).WithConfirmationsCount(chCapacity)

	topos := make([]*TopologyOptions, 0, 8)
	topos = append(topos, &TopologyOptions{
		Name:          QueueName,
		IsDestination: true,
		Durable:       true,
		Declare:       true,
	})

	publisher := NewPublisher(conn, opt,
		WithChannelOptionName("chan.publisher"),
		WithChannelOptionTopology(topos),
		WithChannelOptionNotification(statusCh),
	)
	if !publisher.AwaitStatus(true, LongPoll.Timeout) {
		t.Fatal("publisher not ready yet")
	}
	defer publisher.Channel().QueueDelete(QueueName, false, false, true)

	if _, err := PublishMsgBulkOptions(publisher, opt, MSG_COUNT, "exch.default"); err != nil {
		t.Fatal(err)
	}
	if !ConditionWait(ctxMaster, chCounters.MsgPublished.ValueEquals(MSG_COUNT), LongPoll) {
		t.Error("timeout pushing all the messages", chCounters.MsgPublished.Value())
	}
	publisher.Close()

	batchSelector := NewSafeRand(763482)
	registry := NewSafeRegisterMap()

	// start many consumers feeding events into the same pot
	type ConsumerAttr struct {
		Name          string
		PrefetchCount int
	}
	consumersAttr := []ConsumerAttr{
		{"one", 8},
		{"two", 3},
		{"three", 4},
		{"four", 7},
		{"five", 13},
		{"six", 19},
		{"seven", 21},
	}
	consumers := make([]*Consumer, 0, len(consumersAttr))
	tConsumerInit := time.Now()
	for _, consumerAttr := range consumersAttr {
		optConsumer := DefaultConsumerOptions()
		opt := optConsumer.
			WithQueue(QueueName).
			WithPrefetchTimeout(ShortPoll.Timeout).
			WithPrefetchCount(consumerAttr.PrefetchCount).
			WithName(consumerAttr.Name)

		consumer := NewConsumer(conn, *opt,
			WithChannelOptionName("chan."+consumerAttr.Name),
			WithChannelOptionProcessor(MsgHandlerBulk(batchSelector, registry)),
			WithChannelOptionNotification(statusCh),
		)
		consumers = append(consumers, consumer)
	}
	for i, c := range consumers {
		if !c.AwaitStatus(true, LongPoll.Timeout) {
			t.Fatalf("consumer [%s] not ready yet", consumersAttr[i].Name)
		}
	}
	log.Println("INFO: channel(s) probed for initial UP after", time.Since(tConsumerInit))

	// sever the link some way through consuming
	ConditionWait(ctxMaster, registry.LenGreaterEquals(MSG_COUNT/3), LongVeryFrequentPoll)
	if err := rmqc.killConnections(conn.opt.name); err != nil {
		t.Error(err)
	}
	tConnectionKill := time.Now()

	// make sure both DOWN and back UP happened
	if !conn.AwaitStatus(false, LongPoll.Timeout) {
		t.Fatalf("connection should have gone DOWN")
	}
	for i, c := range consumers {
		if !c.AwaitStatus(false, LongPoll.Timeout) {
			t.Fatalf("consumer [%s] should have gone down", consumersAttr[i].Name)
		}
	}
	log.Println("INFO: channel(s) probed for DOWN after", time.Since(tConnectionKill))

	if !conn.AwaitStatus(true, LongPoll.Timeout) {
		t.Fatalf("connection should have gone back UP")
	}
	// just to cover the code path of AwaitStatus
	for i, c := range consumers {
		if !c.AwaitStatus(true, LongPoll.Timeout) {
			t.Fatalf("consumer [%s] not ready yet", consumersAttr[i].Name)
		}
	}
	log.Println("INFO: channel(s) probed for UP after", time.Since(tConnectionKill))

	// closing a particular consumer should cleanly redirect the messages to the rest
	// do we need using Cancel() to guarantee success?
	victim := consumers[len(consumersAttr)/2]
	victim.Cancel()
	victim.Close()

	// ... and get all messages consumed (eventually) via strict & unique exhaustion tested.
	if !ConditionWait(ctxMaster, chCounters.DataExhausted.ValueEquals(len(consumersAttr)-1), LongPoll) {
		t.Error("timeout waiting for all consumers to exhaust the queue", chCounters.DataExhausted.Value())
	}

	regLen := registry.Length()
	if regLen != MSG_COUNT {
		t.Errorf("incomplete consumption: expected %d vs. read %d", MSG_COUNT, regLen)
	}
}

func TestConsumerExclusive(t *testing.T) {
	QueueName := "workload_consumer_exclusive"
	const MSG_COUNT = 256
	const CONSUMER_BATCH_SIZE = 5
	chCapacity := 2 * MSG_COUNT / 3
	statusCh := make(chan Event, chCapacity)

	ctxMaster, ctxCancel := context.WithCancel(context.TODO())
	defer ctxCancel()

	chCounters := &EventCounters{
		Up:            &SafeCounter{},
		MsgPublished:  &SafeCounter{},
		DataExhausted: &SafeCounter{},
		Unrecoverable: &SafeCounter{},
	}
	go procStatusEvents(ctxMaster, statusCh, chCounters, &recoveringCallbackCounter)

	conn := NewConnection(
		CONN_ADDR_RMQ_LOCAL, amqp.Config{},
		WithConnectionOptionContext(ctxMaster),
		WithConnectionOptionNotification(statusCh),
		WithConnectionOptionName("conn.consumer.excl"),
	)
	defer AwaitConnectionManagerDone(conn)
	defer conn.Close()

	// connection is up
	if !ConditionWait(ctxMaster, chCounters.Up.NotZero, DefaultPoll) {
		t.Fatal("timeout waiting for connection to be ready")
	}

	topos := make([]*TopologyOptions, 0, 8)
	topos = append(topos,
		&TopologyOptions{
			Name:      QueueName,
			Durable:   true,
			Declare:   true,
			Exclusive: true,
		},
	)

	// make a publisher + queues infra
	optPub := DefaultPublisherOptions()
	optPub.
		WithKey(QueueName).
		WithContext(ctxMaster).
		WithConfirmationsCount(chCapacity)

	publisher := NewPublisher(conn, optPub,
		WithChannelOptionName("chan.publisher"),
		WithChannelOptionNotification(statusCh),
		WithChannelOptionTopology(topos),
	)
	defer publisher.Channel().QueueDelete(QueueName, false, false, true)
	if !publisher.AwaitStatus(true, LongPoll.Timeout) {
		t.Fatal("publisher not ready yet")
	}

	// make two consumers, each with a different autoACK policy
	qosCounter := &SafeCounter{}
	countAckAlpha := &SafeCounter{}
	countAckBeta := &SafeCounter{}

	optConsumer := DefaultConsumerOptions()
	optConsumer.
		WithQueue(QueueName).
		WithPrefetchTimeout(ShortPoll.Timeout).
		WithPrefetchCount(CONSUMER_BATCH_SIZE)

	// all messages should go here
	alphaConsumer := NewConsumer(conn,
		*optConsumer.WithName("consumer.alpha").WithExclusive(true),
		WithChannelOptionName("chan.alpha"),
		WithChannelOptionProcessor(MsgHandlerQoS(qosCounter, countAckAlpha, CONSUMER_BATCH_SIZE)),
	)
	if !alphaConsumer.AwaitStatus(true, LongPoll.Timeout) {
		t.Fatal("alphaConsumer not ready yet")
	}
	// the channel being up does not prove the broker accepted the exclusive
	// consume yet; wait for its view before asserting that beta is refused.
	if !rmqc.awaitQueueConsumers(QueueName, 1, LongPoll) {
		t.Fatal("broker did not register the exclusive consumer")
	}
	// the queue is taken by alpha: a second consumer cannot be attached, and the
	// broker refusal is terminal for beta instead of an endless recovery loop
	betaOpt := DefaultConsumerOptions()
	betaOpt.
		WithQueue(QueueName).
		WithPrefetchTimeout(ShortPoll.Timeout).
		WithPrefetchCount(CONSUMER_BATCH_SIZE).
		WithName("consumer.beta").
		WithExclusive(false)
	betaConsumer := NewConsumer(conn,
		betaOpt,
		WithChannelOptionName("chan.beta"),
		WithChannelOptionProcessor(MsgHandlerQoS(qosCounter, countAckBeta, CONSUMER_BATCH_SIZE)),
		WithChannelOptionNotification(statusCh),
	)
	if !betaConsumer.AwaitStatus(false, LongPoll.Timeout) {
		t.Error("betaConsumer should be refused by the exclusive consumer")
	}
	if !ConditionWait(ctxMaster, chCounters.Unrecoverable.NotZero, LongPoll) {
		t.Fatal("betaConsumer should have reported an unrecoverable consume refusal")
	}
	if !betaConsumer.AwaitManager(false, LongPoll.Timeout) {
		t.Error("betaConsumer manager should have stopped after the refusal")
	}
	if !betaConsumer.Channel().IsClosed() {
		t.Error("betaConsumer channel should be closed after the refusal")
	}
	if err := betaConsumer.Close(); err != nil && !errors.Is(err, amqp.ErrClosed) {
		t.Errorf("betaConsumer close: %v", err)
	}

	// push all the messages
	if _, err := PublishMsgBulkOptions(publisher, optPub, MSG_COUNT, "exch.default"); err != nil {
		t.Error(err)
	}
	if !ConditionWait(ctxMaster, chCounters.MsgPublished.ValueEquals(MSG_COUNT), LongPoll) {
		t.Error("timeout pushing all the messages", chCounters.MsgPublished.Value())
	}

	// await full consumption
	if !ConditionWait(ctxMaster, chCounters.DataExhausted.GreaterEquals(2), LongPoll) {
		t.Error("timeout waiting for all consumers to exhaust the queue", chCounters.DataExhausted.Value())
	}

	// Validate the counters: only alpha  should bump the countAck
	batchesCount := MSG_COUNT / CONSUMER_BATCH_SIZE
	ceilAckCount := (MSG_COUNT + CONSUMER_BATCH_SIZE - 1) / CONSUMER_BATCH_SIZE
	if countAckAlpha.Value() != ceilAckCount {
		t.Errorf("Failed -> exclusive Ack: expected %d vs. read %d", ceilAckCount, countAckAlpha.Value())
	}
	if countAckBeta.Value() != 0 {
		t.Errorf("Failed -> excluded Ack: expected %d vs. read %d", 0, countAckBeta.Value())
	}
	// tally-up the total batches count
	if qosCounter.Value() != batchesCount {
		t.Errorf("qosCounter: expected %d vs. read %d", batchesCount, qosCounter.Value())
	}
}

func TestConsumerOptions(t *testing.T) {
	QueueName := "workload_consumer_options"
	MSG_COUNT := 30
	PREFETCH_COUNT := 4
	PREFETCH_SIZE := 0 // avoid using it, any non-zero will block
	CONSUMER_NAME := "punter"
	AUTO_ACK := false
	QOS_GLOBAL := true
	EXCLUSIVE := true
	NO_WAIT := true
	NO_LOCAL := true

	ARG := make(amqp.Table)
	ARG["foo"] = "bar"

	statusCh := make(chan Event, 2*MSG_COUNT)

	validators := []trace.TraceValidator{
		{
			Name: "Consume",
			Tag:  CONSUMER_NAME,
			Expectations: []trace.FieldExpectation{
				{
					Field: "Queue",
					Value: reflect.ValueOf(QueueName),
				},
				{
					Field: "Consumer",
					Value: reflect.ValueOf(CONSUMER_NAME),
				},
				{
					Field: "AutoAck",
					Value: reflect.ValueOf(AUTO_ACK),
				},
				{
					Field: "Exclusive",
					Value: reflect.ValueOf(EXCLUSIVE),
				},
				{
					Field: "NoWait",
					Value: reflect.ValueOf(NO_WAIT),
				},
				{
					Field: "NoLocal",
					Value: reflect.ValueOf(NO_LOCAL),
				},
				{
					Field: "Args",
					Value: reflect.ValueOf(ARG),
				},
			},
		},
		{
			Name: "Qos",
			Expectations: []trace.FieldExpectation{
				{
					Field: "Global",
					Value: reflect.ValueOf(QOS_GLOBAL),
				},
				{
					Field: "PrefetchCount",
					Value: reflect.ValueOf(PREFETCH_COUNT),
				},
				{
					Field: "PrefetchSize",
					Value: reflect.ValueOf(0),
				},
			},
		},
	}
	ctxMaster, ctxCancel := trace.ConsumeTracesContext(validators)
	defer ctxCancel()

	chCounters := &EventCounters{
		Up:            &SafeCounter{},
		MsgPublished:  &SafeCounter{},
		DataExhausted: &SafeCounter{},
		MsgReceived:   &SafeCounter{},
	}
	go procStatusEvents(ctxMaster, statusCh, chCounters, &recoveringCallbackCounter)

	conn := NewConnection(
		CONN_ADDR_RMQ_LOCAL, amqp.Config{},
		WithConnectionOptionContext(ctxMaster),
		WithConnectionOptionNotification(statusCh),
		WithConnectionOptionName("conn.consumer.opt"),
	)
	defer AwaitConnectionManagerDone(conn)
	defer conn.Close()

	// we want testing consumers/publishers reliability as soon as
	// w/out any artificial delay induced by testing the connection up status (tested elsewhere)
	// if !ConditionWait(ctxMaster, chCounters.Up.NotZero, DefaultPoll) {
	// 	t.Fatal("timeout waiting for connection to be ready")
	// }

	topos := make([]*TopologyOptions, 0, 8)
	topos = append(topos, &TopologyOptions{
		Name:    QueueName,
		Durable: true,
		Declare: true,
	})

	optConsumer := DefaultConsumerOptions()
	optConsumer.
		WithQueue(QueueName).
		WithPrefetchTimeout(ShortPoll.Timeout).
		WithPrefetchCount(PREFETCH_COUNT).
		WithAutoAck(AUTO_ACK).
		WithQosGlobal(QOS_GLOBAL).
		WithPrefetchSize(PREFETCH_SIZE).
		WithName(CONSUMER_NAME).
		WithExclusive(EXCLUSIVE).
		WithNoLocal(NO_LOCAL).
		WithNoWait(NO_WAIT).
		WithArgs(ARG)

	alphaConsumer := NewConsumer(conn,
		optConsumer,
		WithChannelOptionName("chan.alpha"),
		WithChannelOptionTopology(topos),
		WithChannelOptionProcessor(defaultPayloadProcessor),
	)
	// to ensure even distribution must have the consumers ready
	if !alphaConsumer.AwaitStatus(true, LongPoll.Timeout) {
		t.Fatal("alphaConsumer not ready yet")
	}

	optPub := DefaultPublisherOptions()
	optPub.
		WithKey(QueueName).
		WithContext(ctxMaster).
		WithConfirmationsCount(2 * MSG_COUNT / 3)

	publisher := NewPublisher(conn, optPub,
		WithChannelOptionName("chan.publisher"),
		WithChannelOptionNotification(statusCh),
	)
	defer publisher.Close()
	defer publisher.Channel().QueueDelete(QueueName, false, false, true)

	if !publisher.AwaitStatus(true, LongPoll.Timeout) {
		t.Fatal("publisher not ready yet")
	}
	if _, err := PublishMsgBulkOptions(publisher, optPub, MSG_COUNT, "exch.default"); err != nil {
		t.Error(err)
	}
	if !ConditionWait(ctxMaster, chCounters.MsgPublished.ValueEquals(MSG_COUNT), LongPoll) {
		t.Error("timeout pushing all the messages", chCounters.MsgPublished.Value())
	}

	// data comes through
	ceilReceivedCount := (MSG_COUNT + PREFETCH_COUNT - 1) / PREFETCH_COUNT
	if !ConditionWait(ctxMaster, chCounters.MsgReceived.GreaterEquals(ceilReceivedCount/2), LongPoll) {
		t.Error("timeout waiting data", chCounters.MsgReceived.Value())
	}

	// await full consumption
	if !ConditionWait(ctxMaster, chCounters.DataExhausted.GreaterEquals(1), DefaultPoll) {
		t.Error("timeout waiting for consumer to exhaust the queue", chCounters.DataExhausted.Value())
	}

	// parameters via API match the ones passed to the wrapped channel
	resultsCh := ctxMaster.Value(trace.TraceChannelResultsName).(chan trace.ErrorTrace)
	if len(resultsCh) > 0 {
		trace := <-resultsCh
		t.Errorf("Failed -> %v", trace.Err)
	}

	// general testing the consumer close/cancel/etc.
	if err := alphaConsumer.Cancel(); err != nil {
		t.Error("cancel", err)
	}
	if err := alphaConsumer.Close(); err != nil {
		t.Error("close", err)
	}
	// still have access to the Channel but ops would now fail
	c := alphaConsumer.Channel()
	if !c.IsClosed() {
		t.Error("channel should be closed")
	}
	conn.Close()
	// cannot cancel with no connection
	if err := c.Cancel(CONSUMER_NAME, false); err == nil {
		t.Error("subsequent cancel (no conn) expected error")
	}
	// but Close is idempotent
	if err := c.Close(); err != nil {
		t.Error("subsequent close (no conn)", err)
	}
	if !alphaConsumer.AwaitStatus(false, LongPoll.Timeout) {
		t.Error("consumer should be done/closed")
	}
}

// TestConcurrentConsumerRecordDispatch is the T11 tracer bullet: a concurrent
// consumer processes records individually, settles each one, and never arms the
// sequential flush timer.
func TestConcurrentConsumerRecordDispatch(t *testing.T) {
	QueueName := "workload_consumer_concurrent"
	const MSG_COUNT = 24
	const PREFETCH_COUNT = 4
	const WORKERS = 2

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	statusCh := make(chan Event, 128)
	chCounters := &EventCounters{
		Up:            &SafeCounter{},
		DataExhausted: &SafeCounter{},
	}
	go procStatusEvents(ctx, statusCh, chCounters, nil)

	conn := NewConnection(
		CONN_ADDR_RMQ_LOCAL, amqp.Config{},
		WithConnectionOptionContext(ctx),
		WithConnectionOptionNotification(statusCh),
		WithConnectionOptionName("conn.consumer.concurrent"),
	)
	defer AwaitConnectionManagerDone(conn)
	defer conn.Close()

	topos := []*TopologyOptions{{
		Name:          QueueName,
		Durable:       true,
		Declare:       true,
		IsDestination: true,
	}}

	registry := NewSafeRegisterMap()
	optConsumer := DefaultConsumerOptions()
	optConsumer.
		WithQueue(QueueName).
		WithPrefetchCount(PREFETCH_COUNT).
		WithProcessorConcurrency(WORKERS)

	consumer := NewConsumer(conn, optConsumer,
		WithChannelOptionName("chan.concurrent"),
		WithChannelOptionTopology(topos),
		WithChannelOptionProcessRecord(func(props *DeliveriesProperties, message DeliveryData) RecordOutcome {
			registry.Set(string(message.Body), "record")
			return RecordAck
		}),
	)
	defer consumer.Channel().QueueDelete(QueueName, false, false, true)
	defer consumer.Close()

	if !consumer.AwaitStatus(true, LongPoll.Timeout) {
		t.Fatal("concurrent consumer not ready")
	}

	optPub := DefaultPublisherOptions()
	optPub.WithKey(QueueName).WithContext(ctx)
	publisher := NewPublisher(conn, optPub, WithChannelOptionName("chan.concurrent.publisher"))
	defer publisher.Close()
	if !publisher.AwaitStatus(true, LongPoll.Timeout) {
		t.Fatal("publisher not ready")
	}
	if _, err := PublishMsgBulkOptions(publisher, optPub, MSG_COUNT, "exch.concurrent"); err != nil {
		t.Error(err)
	}

	if !ConditionWait(ctx, registry.LenEquals(MSG_COUNT), LongPoll) {
		t.Fatalf("timeout processing records: %d/%d", registry.Length(), MSG_COUNT)
	}

	// The concurrent path has no batch-fill timer and must not raise flush events.
	if got := chCounters.DataExhausted.Value(); got != 0 {
		t.Errorf("concurrent path raised %d EventDataExhausted events, want 0", got)
	}

	// Closing the consumer must let the manager exit.
	if err := consumer.Close(); err != nil {
		t.Errorf("consumer close: %v", err)
	}
	if !consumer.AwaitManager(false, DefaultPoll.Timeout) {
		t.Error("consumer manager did not exit after Close")
	}
}

func TestDefaultPayloadProcessor(t *testing.T) {
	t.Run("ack failure is reported", func(t *testing.T) {
		notifier := make(chan Event, 1)
		ch := unitChannel(notifier)
		props := &DeliveriesProperties{ConsumerTag: "tag"}
		messages := []DeliveryData{{DeliveryTag: 11}}

		// No base channel: Ack fails with amqp.ErrClosed.
		defaultPayloadProcessor(props, messages, true, ch)

		event := <-notifier
		if event.Kind != EventMessageReceived {
			t.Errorf("event = %v, want %v", event.Kind, EventMessageReceived)
		}
		if event.SourceName != "tag" {
			t.Errorf("source = %q, want %q", event.SourceName, "tag")
		}
		if !event.Err.IsSet() {
			t.Error("a failed ack should be reported on the event")
		}
	})

	t.Run("no ack needed", func(t *testing.T) {
		notifier := make(chan Event, 1)
		ch := unitChannel(notifier)

		defaultPayloadProcessor(&DeliveriesProperties{}, nil, true, ch)

		event := <-notifier
		if event.Kind != EventMessageReceived || event.Err.IsSet() {
			t.Errorf("event = %+v, want an error-less %v", event, EventMessageReceived)
		}
	})
}

func TestDefaultRecordProcessor(t *testing.T) {
	notifier := make(chan Event, 1)
	ch := unitChannel(notifier)

	outcome := ch.defaultRecordProcessor(&DeliveriesProperties{ConsumerTag: "tag"}, DeliveryData{DeliveryTag: 1})
	if outcome != RecordAck {
		t.Errorf("outcome = %v, want %v", outcome, RecordAck)
	}

	event := <-notifier
	if event.Kind != EventMessageReceived || event.Err.IsSet() {
		t.Errorf("event = %+v, want an error-less %v", event, EventMessageReceived)
	}
}

func TestClientAvailableWithoutBase(t *testing.T) {
	conn := &Connection{}
	ch := &Channel{conn: conn}

	consumer := &Consumer{channel: ch}
	if connected, available := consumer.Available(); connected || available {
		t.Errorf("Consumer.Available() = (%v, %v), want (false, false)", connected, available)
	}

	publisher := &Publisher{channel: ch}
	if connected, available := publisher.Available(); connected || available {
		t.Errorf("Publisher.Available() = (%v, %v), want (false, false)", connected, available)
	}
}
