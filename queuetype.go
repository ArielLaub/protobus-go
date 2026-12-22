package protobus

import (
	"errors"
	"fmt"
	"maps"
	"os"
	"strings"

	amqp "github.com/rabbitmq/amqp091-go"
)

// QueueType is the RabbitMQ queue type a service declares its durable queues
// with: QueueTypeQuorum or QueueTypeClassic. See WithQueueType.
//
// RabbitMQ fixes a queue's type at declaration, and a redeclare whose
// x-queue-type differs from the existing queue's is a 406 PRECONDITION_FAILED
// ("inequivalent arg 'x-queue-type'"). A declare WITHOUT the argument is
// compared with the vhost's default queue type, so a service that never names
// a type cannot start against a quorum queue on a vhost whose default is
// classic. Naming the type removes that dependency on the vhost.
type QueueType string

// The queue types WithQueueType and PROTOBUS_QUEUE_TYPE accept.
const (
	QueueTypeQuorum  QueueType = "quorum"
	QueueTypeClassic QueueType = "classic"
)

// ErrInvalidQueueType reports a queue type that is neither quorum nor classic
// (from WithQueueType, Config.QueueType or PROTOBUS_QUEUE_TYPE), or quorum
// together with WithMaxPriority. It is returned by Dial, Register or
// NewEventListener, before anything touches the broker.
var ErrInvalidQueueType = errors.New("protobus: invalid queue type")

// WithQueueType declares every durable named queue of a service, or of a
// standalone named EventListener, with x-queue-type t: the request queue
// "<Service>", "<Service>.Events", and the ".Retry" and ".DLQ" of each retry
// ladder, on the first start and on every redeclare after a reconnection.
// Without it, Config.QueueType (PROTOBUS_QUEUE_TYPE) applies; with neither,
// no x-queue-type is sent, exactly as before 2.1.0.
//
// Private (anonymous) queues never carry it: they are exclusive and
// auto-delete, which a quorum queue cannot be.
//
// QueueTypeQuorum cannot be combined with WithMaxPriority: a quorum queue does
// not accept x-max-priority (RabbitMQ 4.x refuses it). Quorum queues have two
// built-in priority levels instead: a message priority of 5 or more is high.
//
// The type of an existing queue cannot be changed in place; see
// docs/queue-type.md for switching a live service.
func WithQueueType(t QueueType) EventOption {
	return eventOption{option{
		service:  func(o *serviceOptions) { o.queueType = &t },
		listener: func(o *listenerOptions) { o.queueType = &t },
	}}
}

func (t QueueType) valid() bool { return t == QueueTypeQuorum || t == QueueTypeClassic }

// resolveQueueType returns the queue type a service or listener declares
// with: its own option, validated, else the bus configuration's.
func resolveQueueType(option *QueueType, cfg QueueType) (QueueType, error) {
	if option == nil {
		return cfg, nil
	}
	if !option.valid() {
		return "", fmt.Errorf("%w: WithQueueType must be %q or %q (or omitted), got %q",
			ErrInvalidQueueType, QueueTypeQuorum, QueueTypeClassic, string(*option))
	}
	return *option, nil
}

// withQueueType returns args plus x-queue-type when t is set, and args
// untouched (nil stays nil) when it is not, so an unset type declares exactly
// what earlier versions did.
func withQueueType(args amqp.Table, t QueueType) amqp.Table {
	if t == "" {
		return args
	}
	out := maps.Clone(args)
	if out == nil {
		out = amqp.Table{}
	}
	out["x-queue-type"] = string(t)
	return out
}

// envQueueType reads PROTOBUS_QUEUE_TYPE: unset, empty and "off" leave dst
// alone; anything else is lower-cased into it, and Config.Validate refuses a
// value that is not a queue type, so a typo fails Dial instead of quietly
// declaring the vhost's default type.
func envQueueType(dst *QueueType) {
	v := strings.ToLower(strings.TrimSpace(os.Getenv("PROTOBUS_QUEUE_TYPE")))
	if v == "" || v == "off" {
		return
	}
	*dst = QueueType(v)
}
