package grabbit

import (
	"context"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// TestDeferredConfirmationWithoutHandle covers the confirmation wrapper when the
// publisher channel is not in confirm mode: the embedded amqp handle is nil and
// every accessor must stay safe instead of panicking.
func TestDeferredConfirmationWithoutHandle(t *testing.T) {
	conf := &DeferredConfirmation{Outcome: ConfirmationClosed}

	if conf.Enabled() {
		t.Error("Enabled should be false without an amqp handle")
	}
	if conf.Wait() {
		t.Error("Wait should not report a confirmation without a handle")
	}
	if conf.Acked() {
		t.Error("Acked should not report an acknowledgement without a handle")
	}

	select {
	case <-conf.Done():
	default:
		t.Error("Done should be already closed without a handle")
	}

	// awaiting must not consume the timeout budget: it has nothing to wait for
	start := time.Now()
	got := (&Publisher{}).AwaitDeferredConfirmation(conf, time.Hour)
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Errorf("AwaitDeferredConfirmation waited %v without a handle", elapsed)
	}
	if got.Outcome != ConfirmationDisabled {
		t.Errorf("outcome = %v, want %v", got.Outcome, ConfirmationDisabled)
	}

	if got := (&Publisher{}).AwaitDeferredConfirmation(nil, time.Second); got != nil {
		t.Error("awaiting a nil confirmation should return nil")
	}
}

func TestAwaitDeferredConfirmationTimesOut(t *testing.T) {
	// An amqp handle with a nil done channel cannot settle; only the timer arm
	// can fire, which is exactly the timeout path under test.
	d := &DeferredConfirmation{DeferredConfirmation: &amqp.DeferredConfirmation{}}
	p := &Publisher{opt: PublisherOptions{Context: context.Background()}}

	got := p.AwaitDeferredConfirmation(d, time.Millisecond)
	if got != d {
		t.Error("AwaitDeferredConfirmation() should return the supplied wrapper")
	}
	if got.Outcome != ConfirmationTimeOut {
		t.Errorf("outcome = %v, want %v", got.Outcome, ConfirmationTimeOut)
	}
}

func TestAwaitDeferredConfirmationPublisherContextClosed(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	d := &DeferredConfirmation{DeferredConfirmation: &amqp.DeferredConfirmation{}}
	p := &Publisher{opt: PublisherOptions{Context: ctx}}

	got := p.AwaitDeferredConfirmation(d, time.Hour)
	if got.Outcome != ConfirmationClosed {
		t.Errorf("outcome = %v, want %v", got.Outcome, ConfirmationClosed)
	}
}
