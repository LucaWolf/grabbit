package grabbit

// ClientType defines the class of objects that interact with the amqp functionality.
// Used mostly for sending alerts about specific functionality areas.
type ClientType int

//go:generate stringer -type=ClientType -trimprefix=Cli
const (
	CliConnection ClientType = iota
	CliChannel
)

// EventType defines the class of alerts sent to the application layer.
type EventType int

//go:generate stringer -type=EventType -trimprefix=Event
const (
	EventUp EventType = iota
	EventDown
	EventCannotEstablish
	EventBlocked
	EventUnBlocked
	EventClosed
	EventMessageReceived  // only when defaultPayloadProcessor
	EventMessagePublished // only when defaultNotifyPublish
	EventMessageReturned  // only when defaultNotifyReturn
	EventConfirm          // when publisher cannot be put in confirm mode
	EventQos
	EventConsume
	EventDefineTopology
	EventDataExhausted
	EventDataPartial
	// EventUnrecoverable: the component stopped recovering because the broker
	// refused an operation in a way that repeating the identical request cannot
	// fix (e.g. a consume refused with 403/404/405/406). The application must
	// recreate the component; see [Channel.recover] and ADR-0009.
	EventUnrecoverable
)

// Event defines a simple body structure for the alerts received
// via the notification channels passed in [WithChannelOptionNotification]
// and [WithConnectionOptionNotification].
type Event struct {
	SourceType ClientType    // origin type
	SourceName string        // origin tag
	TargetName string        // affected tag
	Kind       EventType     // type of event
	Err        OptionalError // low level error
}

// raise pushes an event type from a particular connection or channel
// over the provided notification channel. If the notification channel does not have enough capacity,
// it ignores the event and does nothing.
//
// See WithChannelOptionNotification and WithConnectionOptionNotification
func (event Event) raise(ch chan Event) {
	select {
	case ch <- event:
	default:
		// chan has not enough capacity, dump this alert
	}
}
