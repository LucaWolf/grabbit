package grabbit

import (
	amqp "github.com/rabbitmq/amqp091-go"
)

// ConfirmationOutcome describes how a publish confirmation was resolved.
type ConfirmationOutcome int

//go:generate stringer -type=ConfirmationOutcome  -linecomment
const (
	ConfirmationTimeOut  ConfirmationOutcome = iota // no timely response
	ConfirmationClosed                              // data confirmation channel is closed
	ConfirmationDisabled                            // base channel has not been put into confirm mode
	ConfirmationPrevious                            // lower sequence number than expected
	ConfirmationACK                                 // ACK (publish confirmed)
	ConfirmationNAK                                 // NAK (publish negative acknowledgement)
)

// DeferredConfirmation wraps [amqp.DeferredConfirmation] with additional data.
// It inherits (by embedding) the original fields and functionality from the
// amqp object, except Wait/Acked/Done which are nil-safe here.
//
// The embedded handle only exists when the publisher channel is in confirm mode
// (see [PublisherOptions.WithConfirmationsCount]). With confirmations disabled it
// is nil, [DeferredConfirmation.Enabled] reports false and
// [DeferredConfirmation.Outcome] is [ConfirmationDisabled]; the publish itself
// still happened, but no broker acknowledgement will ever arrive. Promoted fields
// such as DeliveryTag only carry data while Enabled is true.
type DeferredConfirmation struct {
	*amqp.DeferredConfirmation                     // wrapped low level confirmation
	Outcome                    ConfirmationOutcome // acknowledgment received stats
	RequestSequence            uint64              // sequence of the original request (GetNextPublishSeqNo)
	ChannelName                string              // channel name of the publisher
	Queue                      string              // queue name of the publisher
}

// noConfirmationDone is the already-closed channel Done returns when there is no
// confirmation to wait for.
var noConfirmationDone = func() <-chan struct{} {
	done := make(chan struct{})
	close(done)
	return done
}()

// Enabled reports whether a confirmation handle exists, i.e. the publisher channel
// is in confirm mode. When false no broker confirmation will ever arrive and the
// outcome is [ConfirmationDisabled].
func (d *DeferredConfirmation) Enabled() bool {
	return d != nil && d.DeferredConfirmation != nil
}

// Done returns the channel closed once the confirmation is settled, or an
// already-closed channel when there is no confirmation to wait for.
// It mirrors [amqp.DeferredConfirmation.Done] without panicking on a missing handle.
func (d *DeferredConfirmation) Done() <-chan struct{} {
	if !d.Enabled() {
		return noConfirmationDone
	}
	return d.DeferredConfirmation.Done()
}

// Wait waits for the confirmation and reports whether it arrived, returning false
// immediately when there is no confirmation to wait for.
// It mirrors [amqp.DeferredConfirmation.Wait] without panicking on a missing handle.
func (d *DeferredConfirmation) Wait() bool {
	if !d.Enabled() {
		return false
	}
	return d.DeferredConfirmation.Wait()
}

// Acked reports whether the broker acknowledged the publish, returning false when
// there is no confirmation to check.
// It mirrors [amqp.DeferredConfirmation.Acked] without panicking on a missing handle.
func (d *DeferredConfirmation) Acked() bool {
	if !d.Enabled() {
		return false
	}
	return d.DeferredConfirmation.Acked()
}
