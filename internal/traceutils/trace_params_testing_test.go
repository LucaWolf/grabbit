//go:build test_env

package traceutils

import (
	"context"
	"reflect"
	"testing"

	amqp "github.com/rabbitmq/amqp091-go"
)

// TestTraceEmitters pins every emitter's trace name, tag and payload. These are
// the contract the root package's tests assert against, so a rename or a swapped
// argument must fail here instead of surfacing as a silent no-op expectation.
func TestTraceEmitters(t *testing.T) {
	args := amqp.Table{"x-match": "all"}
	msg := amqp.Publishing{ContentType: "text/plain", Body: []byte("payload")}

	tests := []struct {
		name  string
		tag   string
		emit  func(context.Context)
		value any
	}{
		{"Confirm", "", func(ctx context.Context) { Confirm(ctx, true) }, ParamsConfirm{NoWait: true}},
		{"Consume", "consumer", func(ctx context.Context) {
			Consume(ctx, "queue", "consumer", true, true, true, true, args)
		}, ParamsConsume{Queue: "queue", Consumer: "consumer", AutoAck: true, Exclusive: true, NoLocal: true, NoWait: true, Args: args}},
		{"ConsumeWithContext", "consumer", func(ctx context.Context) {
			ConsumeWithContext(ctx, "queue", "consumer", true, true, true, true, args)
		}, ParamsConsume{Queue: "queue", Consumer: "consumer", AutoAck: true, Exclusive: true, NoLocal: true, NoWait: true, Args: args}},
		{"ExchangeBind", "destination", func(ctx context.Context) {
			ExchangeBind(ctx, "destination", "key", "source", true, args)
		}, ParamsExchangeBind{Destination: "destination", Key: "key", Source: "source", NoWait: true, Args: args}},
		{"ExchangeDeclare", "exchange", func(ctx context.Context) {
			ExchangeDeclare(ctx, "exchange", "topic", true, true, true, true, args)
		}, ParamsExchangeDeclare{Name: "exchange", Kind: "topic", Durable: true, AutoDelete: true, Internal: true, NoWait: true, Args: args}},
		{"ExchangeDelete", "exchange", func(ctx context.Context) {
			ExchangeDelete(ctx, "exchange", true, true)
		}, ParamsExchangeDelete{Exchange: "exchange", IfUnused: true, NoWait: true}},
		{"Flow", "", func(ctx context.Context) { Flow(ctx, true) }, ParamsFlow{Active: true}},
		{"Get", "queue", func(ctx context.Context) { Get(ctx, "queue", true) }, ParamsGet{Queue: "queue", AutoAck: true}},
		{"Publish", "exchange.key", func(ctx context.Context) {
			Publish(ctx, "exchange", "key", true, true, msg)
		}, ParamsPublishWithContext{Exchange: "exchange", Key: "key", Mandatory: true, Immediate: true, Msg: msg}},
		{"PublishWithContext", "key", func(ctx context.Context) {
			PublishWithContext(ctx, "exchange", "key", true, true, msg)
		}, ParamsPublishWithContext{Exchange: "exchange", Key: "key", Mandatory: true, Immediate: true, Msg: msg}},
		{"PublishWithDeferredConfirm", "exchange.key", func(ctx context.Context) {
			PublishWithDeferredConfirm(ctx, "exchange", "key", true, true, msg)
		}, ParamsPublishWithContext{Exchange: "exchange", Key: "key", Mandatory: true, Immediate: true, Msg: msg}},
		{"PublishWithDeferredConfirmWithContext", "key", func(ctx context.Context) {
			PublishWithDeferredConfirmWithContext(ctx, "exchange", "key", true, true, msg)
		}, ParamsPublishWithContext{Exchange: "exchange", Key: "key", Mandatory: true, Immediate: true, Msg: msg}},
		{"Qos", "", func(ctx context.Context) { Qos(ctx, 10, 20, true) }, ParamsQoS{PrefetchCount: 10, PrefetchSize: 20, Global: true}},
		{"QueueBind", "queue", func(ctx context.Context) {
			QueueBind(ctx, "queue", "key", "exchange", true, args)
		}, ParamsQueueBind{Queue: "queue", Key: "key", Exchange: "exchange", NoWait: true, Args: args}},
		{"QueueDeclare", "queue", func(ctx context.Context) {
			QueueDeclare(ctx, "queue", true, true, true, true, args)
		}, ParamsQueueDeclare{Name: "queue", Durable: true, AutoDelete: true, Exclusive: true, NoWait: true, Args: args}},
		{"QueueDeclarePassive", "queue", func(ctx context.Context) {
			QueueDeclarePassive(ctx, "queue", true, true, true, true, args)
		}, ParamsQueueDeclare{Name: "queue", Durable: true, AutoDelete: true, Exclusive: true, NoWait: true, Args: args}},
		{"QueueDelete", "queue", func(ctx context.Context) {
			QueueDelete(ctx, "queue", true, true, true)
		}, ParamsQueueDelete{Queue: "queue", IfUnused: true, IfEmpty: true, NoWait: true}},
		{"QueuePurge", "queue", func(ctx context.Context) {
			QueuePurge(ctx, "queue", true)
		}, ParamsQueuePurge{Queue: "queue", NoWait: true}},
		// QueueUnbind reuses ParamsQueueBind and leaves NoWait at its zero value.
		{"QueueUnbind", "queue", func(ctx context.Context) {
			QueueUnbind(ctx, "queue", "key", "exchange", args)
		}, ParamsQueueBind{Queue: "queue", Key: "key", Exchange: "exchange", Args: args}},
		{"Recover", "", func(ctx context.Context) { Recover(ctx, true) }, ParamsRecover{Requeue: true}},
		{"Tx", "", func(ctx context.Context) { Tx(ctx) }, ParamsTx{}},
		{"TxCommit", "", func(ctx context.Context) { TxCommit(ctx) }, ParamsTxCommit{}},
		{"TxRollback", "", func(ctx context.Context) { TxRollback(ctx) }, ParamsTxRollback{}},
	}

	params := make(chan ParamsTrace, len(tests))
	ctx := context.WithValue(context.Background(), TraceChannelParamsName, params)

	for _, tt := range tests {
		tt.emit(ctx)
	}

	got := make(map[string]ParamsTrace, len(tests))
	for range tests {
		trace := <-params
		got[trace.Name] = trace
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			trace, ok := got[tt.name]
			if !ok {
				t.Fatalf("no %s trace emitted", tt.name)
			}
			if trace.Tag != tt.tag {
				t.Errorf("Tag = %q, want %q", trace.Tag, tt.tag)
			}
			if !reflect.DeepEqual(trace.Value, tt.value) {
				t.Errorf("Value = %#v, want %#v", trace.Value, tt.value)
			}
		})
	}
}

// TestTraceEmittersWithoutChannel proves the documented opt-in: under test_env a
// trace call still no-ops when the context carries no params channel.
func TestTraceEmittersWithoutChannel(t *testing.T) {
	ctx := context.Background()
	args := amqp.Table{"x-match": "all"}
	msg := amqp.Publishing{Body: []byte("payload")}

	// Must not panic or block.
	Confirm(ctx, true)
	Consume(ctx, "queue", "consumer", true, true, true, true, args)
	ConsumeWithContext(ctx, "queue", "consumer", true, true, true, true, args)
	ExchangeBind(ctx, "destination", "key", "source", true, args)
	ExchangeDeclare(ctx, "exchange", "topic", true, true, true, true, args)
	ExchangeDelete(ctx, "exchange", true, true)
	Flow(ctx, true)
	Get(ctx, "queue", true)
	Publish(ctx, "exchange", "key", true, true, msg)
	PublishWithContext(ctx, "exchange", "key", true, true, msg)
	PublishWithDeferredConfirm(ctx, "exchange", "key", true, true, msg)
	PublishWithDeferredConfirmWithContext(ctx, "exchange", "key", true, true, msg)
	Qos(ctx, 10, 20, true)
	QueueBind(ctx, "queue", "key", "exchange", true, args)
	QueueDeclare(ctx, "queue", true, true, true, true, args)
	QueueDeclarePassive(ctx, "queue", true, true, true, true, args)
	QueueDelete(ctx, "queue", true, true, true)
	QueuePurge(ctx, "queue", true)
	QueueUnbind(ctx, "queue", "key", "exchange", args)
	Recover(ctx, true)
	Tx(ctx)
	TxCommit(ctx)
	TxRollback(ctx)
}
