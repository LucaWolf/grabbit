package grabbit

import "context"

// PublisherUsageOptions defines parameters for driving the publishers
// behavior and indicating to the supporting channel that publishing
// operations are enabled.
type PublisherUsageOptions struct {
	ConfirmationCount  int  // size of publishing confirmations over the amqp channel; 0 disables confirm mode
	ConfirmationNoWait bool // publisher confirmation mode parameter
	IsPublisher        bool // indicates if this chan is used for publishing

}

// PublisherOptions defines publisher specific parameters. Mostly used as defaults for
// sending messages and inner channel functionality.
type PublisherOptions struct {
	PublisherUsageOptions
	Context   context.Context // controlling environment
	Exchange  string          // routing exchange
	Key       string          // routing key (usually queue name)
	Mandatory bool            // delivery is mandatory
	Immediate bool            // delivery is immediate
}

// DefaultPublisherOptions creates some sane defaults for publishing messages.
// Note: The Message/payload itself must still be an amqp.Publishing object,
// fully under application's control.
//
// Confirmation mode is enabled by default (a 10-deep confirmation buffer). Pass
// [PublisherOptions.WithConfirmationsCount](0) to publish fire-and-forget.
func DefaultPublisherOptions() PublisherOptions {
	return PublisherOptions{
		PublisherUsageOptions: PublisherUsageOptions{
			ConfirmationCount:  10,
			ConfirmationNoWait: false,
			IsPublisher:        true,
		},
		Context:   context.TODO(),
		Exchange:  "",
		Key:       "",
		Mandatory: false,
		Immediate: false,
	}
}

// WithConfirmationNoWait sets publisher's confirmation mode.
// Returns the updated PublisherOptions.
//
// WARNING: True parameter seems to block the Confirm operation on the channel.
func (opt *PublisherOptions) WithConfirmationNoWait(confNoWait bool) *PublisherOptions {
	opt.ConfirmationNoWait = confNoWait
	return opt
}

// WithContext sets the publisher's context.
//
// This context is specific to publishing operations and may be different than the supporting channel's context.
// We still recommended using the same value for both though unless you want strict control of e.g.
// [Publish, PublishWithOptions, PublishDeferredConfirm, PublishDeferredConfirmWithOptions, AwaitDeferredConfirmation].
// Returns the updated PublisherOptions.
func (opt *PublisherOptions) WithContext(ctx context.Context) *PublisherOptions {
	opt.Context = ctx
	return opt
}

// WithExchange sets the publisher's routing exchange.
// Returns the updated PublisherOptions.
func (opt *PublisherOptions) WithExchange(exchange string) *PublisherOptions {
	opt.Exchange = exchange
	return opt
}

// WithKey sets the publisher's routing key.
// Returns the updated PublisherOptions.
func (opt *PublisherOptions) WithKey(key string) *PublisherOptions {
	opt.Key = key
	return opt
}

// WithMandatory sets the deliveries being mandatory flag.
// Returns the updated PublisherOptions.
func (opt *PublisherOptions) WithMandatory(mandatory bool) *PublisherOptions {
	opt.Mandatory = mandatory
	return opt
}

// WithImmediate sets the deliveries being immediate flag.
// Returns the updated PublisherOptions.
//
// WARNING: True is no longer supported by recent RabbitMQ server.
// Other engines like LavinMQ (v2.5.1) seem to work fine.
// (Ref: https://github.com/streadway/amqp/issues/45)
func (opt *PublisherOptions) WithImmediate(immediate bool) *PublisherOptions {
	opt.Immediate = immediate
	return opt
}

// WithConfirmationsCount sets the number of confirmations required (capacity of amqp.Confirmation).
// Pass a zero value to disable the publishing confirmation mechanism.
//
// Disabling means the publisher channel is not put into confirm mode: publishes are
// fire-and-forget and the broker sends no acknowledgements. Consequences:
//   - [Publisher.Publish] only reports transport errors, not broker rejections or
//     dropped messages;
//   - the default [CallbackNotifyPublish] stops firing, so no
//     [EventMessagePublished] events are raised;
//   - [Publisher.PublishDeferredConfirm] yields a confirmation without an amqp
//     handle ([DeferredConfirmation.Enabled] false, outcome
//     [ConfirmationDisabled]).
//
// Useful for loss-tolerant or high-rate traffic (metrics, logs, expirable/derivable
// data) where the per-message acknowledgement cost is not worth paying.
//
// Note: AMQP does not allow confirm mode and transactions on the same channel, so
// transactional work must use a plain [Channel] (via [NewChannel]), which never
// selects confirm mode. Setting the count below zero behaves like zero.
//
// Returns the updated PublisherOptions.
func (opt *PublisherOptions) WithConfirmationsCount(count int) *PublisherOptions {
	opt.ConfirmationCount = count
	return opt
}
