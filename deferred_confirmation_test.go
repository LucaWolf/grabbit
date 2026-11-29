package grabbit

import (
	"testing"
	"time"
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
