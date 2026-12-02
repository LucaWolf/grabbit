package traceutils

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// traceResult waits for the validator consumer to report a failure on the
// results channel. Silence is the pass signal, so a timed-out read is success.
func traceResult(t *testing.T, ctx context.Context) error {
	t.Helper()

	results := ctx.Value(TraceChannelResultsName).(chan ErrorTrace)

	select {
	case result := <-results:
		return result.Err
	case <-time.After(100 * time.Millisecond):
		return nil
	}
}

func sendTrace(ctx context.Context, trace ParamsTrace) {
	params := ctx.Value(TraceChannelParamsName).(chan ParamsTrace)
	params <- trace
}

func TestParamsTraceString(t *testing.T) {
	tests := []struct {
		name  string
		trace ParamsTrace
		want  string
	}{
		{"with tag", ParamsTrace{Name: "QueueDeclare", Tag: "work"}, "QueueDeclare.work"},
		{"without tag", ParamsTrace{Name: "Confirm"}, "Confirm."},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.trace.String(); got != tt.want {
				t.Errorf("ParamsTrace.String() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestConsumeTracesContextValidators(t *testing.T) {
	args := amqp.Table{"x-queue-type": "quorum"}

	tests := []struct {
		name       string
		trace      ParamsTrace
		validators []TraceValidator
		wantErr    string
	}{
		{
			name: "matching scalar and map fields",
			trace: ParamsTrace{
				Name: "QueueDeclare",
				Tag:  "work",
				Value: ParamsQueueDeclare{
					Name: "work", Durable: true, Args: args,
				},
			},
			validators: []TraceValidator{{
				Name: "QueueDeclare",
				Tag:  "work",
				Expectations: []FieldExpectation{
					{Field: "Durable", Value: reflect.ValueOf(true)},
					{Field: "Args", Value: reflect.ValueOf(args)},
				},
			}},
		},
		{
			name: "missing field",
			trace: ParamsTrace{
				Name:  "QueueDeclare",
				Tag:   "work",
				Value: ParamsQueueDeclare{Name: "work"},
			},
			validators: []TraceValidator{{
				Name: "QueueDeclare",
				Tag:  "work",
				Expectations: []FieldExpectation{
					{Field: "NoSuchField", Value: reflect.ValueOf(true)},
				},
			}},
			wantErr: "field NoSuchField not found",
		},
		{
			name: "scalar mismatch",
			trace: ParamsTrace{
				Name:  "QueueDeclare",
				Tag:   "work",
				Value: ParamsQueueDeclare{Name: "work", Durable: true},
			},
			validators: []TraceValidator{{
				Name: "QueueDeclare",
				Tag:  "work",
				Expectations: []FieldExpectation{
					{Field: "Durable", Value: reflect.ValueOf(false)},
				},
			}},
			wantErr: "field Durable mismatch",
		},
		{
			name: "map mismatch",
			trace: ParamsTrace{
				Name:  "QueueDeclare",
				Tag:   "work",
				Value: ParamsQueueDeclare{Name: "work", Args: args},
			},
			validators: []TraceValidator{{
				Name: "QueueDeclare",
				Tag:  "work",
				Expectations: []FieldExpectation{
					{Field: "Args", Value: reflect.ValueOf(amqp.Table{"x-queue-type": "classic"})},
				},
			}},
			wantErr: "field Args mismatch",
		},
		{
			name: "no matching validator is accepted silently",
			trace: ParamsTrace{
				Name:  "QueueDeclare",
				Tag:   "other",
				Value: ParamsQueueDeclare{Name: "other"},
			},
			validators: []TraceValidator{{
				Name: "QueueDeclare",
				Tag:  "work",
				Expectations: []FieldExpectation{
					{Field: "Durable", Value: reflect.ValueOf(true)},
				},
			}},
		},
		{
			name:  "nil validators is accepted silently",
			trace: ParamsTrace{Name: "Confirm", Value: ParamsConfirm{NoWait: true}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := ConsumeTracesContext(tt.validators)
			defer cancel()

			sendTrace(ctx, tt.trace)
			err := traceResult(t, ctx)
			if tt.wantErr == "" {
				if err != nil {
					t.Fatalf("unexpected validation error: %v", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("expected error containing %q, got none", tt.wantErr)
			}
			if !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("error = %q, want substring %q", err, tt.wantErr)
			}
		})
	}
}

func TestConsumeTracesContextCancellation(t *testing.T) {
	ctx, cancel := ConsumeTracesContext(nil)

	if ctx.Err() != nil {
		t.Fatalf("fresh context is already done: %v", ctx.Err())
	}
	if _, ok := ctx.Value(TraceChannelParamsName).(chan ParamsTrace); !ok {
		t.Fatal("params channel missing from context")
	}
	if _, ok := ctx.Value(TraceChannelResultsName).(chan ErrorTrace); !ok {
		t.Fatal("results channel missing from context")
	}

	cancel()

	select {
	case <-ctx.Done():
	case <-time.After(100 * time.Millisecond):
		t.Fatal("context was not cancelled")
	}

	// The cancel function is idempotent; a second call must not panic.
	cancel()
}

func TestConsumeTracesContextReportsEveryFailure(t *testing.T) {
	ctx, cancel := ConsumeTracesContext([]TraceValidator{{
		Name: "QueueDelete",
		Tag:  "work",
		Expectations: []FieldExpectation{
			{Field: "IfUnused", Value: reflect.ValueOf(true)},
			{Field: "IfEmpty", Value: reflect.ValueOf(true)},
		},
	}})
	defer cancel()

	sendTrace(ctx, ParamsTrace{
		Name:  "QueueDelete",
		Tag:   "work",
		Value: ParamsQueueDelete{Queue: "work", IfUnused: false, IfEmpty: false},
	})

	results := ctx.Value(TraceChannelResultsName).(chan ErrorTrace)
	for i := range 2 {
		select {
		case result := <-results:
			if result.Name != "QueueDelete" || result.Tag != "work" {
				t.Errorf("result = %+v, want the sent trace identity", result)
			}
			if result.Err == nil {
				t.Errorf("result %d carries no error", i)
			}
		case <-time.After(time.Second):
			t.Fatalf("expected failure %d, got none", i)
		}
	}
}

func ExampleParamsTrace_String() {
	fmt.Println(ParamsTrace{Name: "QueueDeclare", Tag: "work"}.String())
	// Output: QueueDeclare.work
}
