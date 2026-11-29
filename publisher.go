package grabbit

import (
	"fmt"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// Publisher implements an object allowing calling applications
// to publish messages on already established connections.
// Create a publisher instance by calling [NewPublisher].
type Publisher struct {
	channel *Channel         // assigned channel
	opt     PublisherOptions // specific options
}

// defaultNotifyPublish provides a base implementation of [CallbackNotifyPublish] which can be
// overwritten with [WithChannelOptionNotifyPublish]. If confirm.Ack is false
// it sends an [EventMessagePublished] kind of event over the notification channel
// (see [WithChannelOptionNotification]) with a literal error containing the delivery tag;
// on success the event is raised with no error set.
func defaultNotifyPublish(confirm amqp.Confirmation, ch *Channel) {
	optError := OptionalError{}
	if !confirm.Ack {
		optError = SomeErrFromString(
			fmt.Sprintf("delivery tag %d confirmation %v", confirm.DeliveryTag, confirm.Ack),
		)
	}
	Event{
		SourceType: CliChannel,
		SourceName: ch.opt.name,
		Kind:       EventMessagePublished,
		Err:        optError,
	}.raise(ch.opt.notifier)
}

// defaultNotifyReturn provides a base implementation of [CallbackNotifyReturn] which can be
// overwritten with [WithChannelOptionNotifyReturn].
// It sends an [EventMessageReturned] kind of event over the notification channel
// (see [WithChannelOptionNotification]) with a literal error containing the return message ID.
func defaultNotifyReturn(msg amqp.Return, ch *Channel) {
	Event{
		SourceType: CliChannel,
		SourceName: ch.opt.name,
		Kind:       EventMessageReturned,
		Err: SomeErrFromString(
			fmt.Sprintf("message %s returned", msg.MessageId),
		),
	}.raise(ch.opt.notifier)
}

// Channel returns the managed [Channel] which can be further used to extract [SafeBaseChan]
func (p *Publisher) Channel() *Channel {
	return p.channel
}

// NewPublisher creates a publisher with the desired options.
// It creates and opens a new dedicated [Channel] using the passed shared connection.
func NewPublisher(conn *Connection, opt PublisherOptions, optionFuncs ...func(*ChannelOptions)) *Publisher {
	useParams := ChanUsageParameters{
		PublisherUsageOptions: opt.PublisherUsageOptions,
	}
	// copy first so the caller-owned variadic backing array is never mutated;
	// usage params stay last so they override any user-supplied ones.
	chanOpt := append(append([]func(*ChannelOptions){}, optionFuncs...),
		WithChannelOptionUsageParams(useParams))

	return &Publisher{
		channel: NewChannel(conn, chanOpt...),
		opt:     opt,
	}
}

// AwaitDeferredConfirmation waits for the confirmation of a deferred action and updates its outcome.
//
// It takes in a deferred confirmation object and a time duration for the timeout.
// It returns the updated deferred confirmation object.
//
// When the channel is not in confirm mode (or d is nil) there is nothing to wait
// for: the outcome is set to [ConfirmationDisabled] and the call returns
// immediately, without consuming the timeout (see [DeferredConfirmation.Enabled]).
func (p *Publisher) AwaitDeferredConfirmation(d *DeferredConfirmation, tmr time.Duration) *DeferredConfirmation {
	// Enabled is nil-safe, so one test covers both a missing handle and a nil wrapper.
	if !d.Enabled() {
		if d != nil {
			d.Outcome = ConfirmationDisabled
		}
		return d
	}

	select {
	case <-time.After(tmr):
		d.Outcome = ConfirmationTimeOut
	case <-p.opt.Context.Done():
		d.Outcome = ConfirmationClosed
	// FIXME: could this be triggered by recovery before the channel's context?
	case <-d.Done():
		if d.RequestSequence > d.DeliveryTag {
			d.Outcome = ConfirmationPrevious
		} else if d.Acked() {
			d.Outcome = ConfirmationACK
		} else {
			d.Outcome = ConfirmationNAK
		}
	}

	return d
}

// Publish wraps the amqp.PublishWithContext using the internal [PublisherOptions]
// cached when the publisher was created.
func (p *Publisher) Publish(msg amqp.Publishing) error {

	if p.channel.IsClosed() {
		return amqp.ErrClosed
	}

	return p.channel.PublishWithContext(
		p.opt.Context, p.opt.Exchange, p.opt.Key, p.opt.Mandatory, p.opt.Immediate,
		msg)
}

// PublishDeferredConfirm wraps the amqp.PublishWithDeferredConfirmWithContext using the internal [PublisherOptions]
// cached when the publisher was created.
//
// When the channel is not in confirm mode (see
// [PublisherOptions.WithConfirmationsCount]) the returned confirmation has no
// amqp handle: [DeferredConfirmation.Enabled] reports false and
// [DeferredConfirmation.Outcome] is already [ConfirmationDisabled]. The message
// itself is published as usual.
func (p *Publisher) PublishDeferredConfirm(msg amqp.Publishing) (*DeferredConfirmation, error) {
	if p.channel.IsClosed() {
		return nil, amqp.ErrClosed
	}

	var err error
	confirmation := &DeferredConfirmation{
		Outcome:         ConfirmationClosed,
		ChannelName:     p.channel.Name(),
		Queue:           p.channel.Queue(),
		RequestSequence: p.channel.GetNextPublishSeqNo(),
	}
	confirmation.DeferredConfirmation, err = p.channel.PublishWithDeferredConfirmWithContext(
		p.opt.Context, p.opt.Exchange, p.opt.Key, p.opt.Mandatory, p.opt.Immediate, msg)
	if err == nil && !confirmation.Enabled() {
		confirmation.Outcome = ConfirmationDisabled // confirm mode off: nothing to await
	}

	return confirmation, err
}

// PublishWithOptions wraps the amqp.PublishWithContext using the passed options.
func (p *Publisher) PublishWithOptions(opt PublisherOptions, msg amqp.Publishing) error {

	if p.channel.IsClosed() {
		return amqp.ErrClosed
	}

	return p.channel.PublishWithContext(
		opt.Context, opt.Exchange, opt.Key, opt.Mandatory, opt.Immediate,
		msg)
}

// PublishDeferredConfirmWithOptions wraps the amqp.PublishWithDeferredConfirmWithContext using the passed options.
//
// The confirm-mode caveat of [Publisher.PublishDeferredConfirm] applies here too.
func (p *Publisher) PublishDeferredConfirmWithOptions(opt PublisherOptions, msg amqp.Publishing) (*DeferredConfirmation, error) {
	if p.channel.IsClosed() {
		return nil, amqp.ErrClosed
	}

	var err error
	confirmation := &DeferredConfirmation{
		Outcome:         ConfirmationClosed,
		ChannelName:     p.channel.Name(),
		Queue:           p.channel.Queue(),
		RequestSequence: p.channel.GetNextPublishSeqNo(),
	}
	confirmation.DeferredConfirmation, err = p.channel.PublishWithDeferredConfirmWithContext(
		opt.Context, opt.Exchange, opt.Key, opt.Mandatory, opt.Immediate, msg)
	if err == nil && !confirmation.Enabled() {
		confirmation.Outcome = ConfirmationDisabled // confirm mode off: nothing to await
	}

	return confirmation, err
}

// Available returns the status of both the underlying connection and channel.
// (prefer using AwaitStatus method)
func (p *Publisher) Available() (bool, bool) {
	return !p.channel.conn.IsClosed(), !p.channel.IsClosed()
}

// AwaitStatus waits till the channel is in the desired state or timeout expires.
// It delegates operation to the supporting [Channel].
// Pass 'true' for testing open/active, 'false' for testing if closed.
func (p *Publisher) AwaitStatus(established bool, timeout time.Duration) bool {
	return p.channel.AwaitStatus(established, timeout)
}

// AwaitManager waits till the managing goroutine is in the desired state or timeout expires.
// Provided as a helper tool to confirm the lifespan of the Connection has expired
// (no goroutine leak) and not usually called from the user application layer.
// It delegates operation to the supporting [Channel].
func (p *Publisher) AwaitManager(active bool, timeout time.Duration) bool {
	return p.channel.AwaitManager(active, timeout)
}

// Close shuts down cleanly the publisher channel.
func (p *Publisher) Close() error {
	return p.channel.Close()
}
