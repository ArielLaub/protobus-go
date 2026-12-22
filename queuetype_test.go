package protobus

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/ArielLaub/protobus-go/v2/internal/fakebroker"
	"github.com/ArielLaub/protobus-go/v2/internal/testpb"
)

// WithQueueType decides the x-queue-type argument of every DURABLE NAMED queue
// a service declares: the request queue, <Svc>.Events, and the retry ladder of
// each (.Retry, .DLQ).
//
// The guarantees under test:
//   - unset, every declaration is byte-identical to 2.0.0 (no x-queue-type key
//     at all), so an upgrade alone never meets a 406 on an existing queue;
//   - set, EVERY durable named queue carries it: a service whose main queue is
//     quorum but whose .Retry is still declared without a type restarts into
//     exactly the 406 this option exists to prevent;
//   - anonymous queues never carry it: they are exclusive, and a quorum queue
//     cannot be exclusive.

var durableCalcQueues = []string{
	"Test.Calc", "Test.Calc.Retry", "Test.Calc.DLQ",
	"Test.Calc.Events", "Test.Calc.Events.Retry", "Test.Calc.Events.DLQ",
}

var eventRetryOn = WithEventRetry(EventRetryPolicy{MaxRetries: 2, Delay: time.Second})

// startCalcWithEvents starts the calc service with every durable queue
// protobus can declare: request retry (the default) and event retry on.
func startCalcWithEvents(t *testing.T, b *fakebroker.Broker, cfg Config, opts ...ServiceOption) *Service {
	t.Helper()
	bus := dialTest(t, b, cfg)
	svc, err := bus.Register(&calcServiceDesc, newCalcImpl(), append([]ServiceOption{eventRetryOn}, opts...)...)
	if err != nil {
		t.Fatal(err)
	}
	if err := Subscribe(testCtx(t), svc.Events(), func(context.Context, *testpb.Ping, EventInfo) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err := svc.Start(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	return svc
}

// sentArgs is what the last declare of a queue SENT, not what the queue has.
func sentArgs(t *testing.T, b *fakebroker.Broker, queue string) amqp.Table {
	t.Helper()
	d := b.Declares(queue)
	if len(d) == 0 {
		t.Fatalf("%s was never declared", queue)
	}
	return d[len(d)-1]
}

func TestQueueTypeUnsetIsByteIdentical(t *testing.T) {
	b := fakebroker.New()
	startCalcWithEvents(t, b, fastConfig())
	for _, name := range []string{"Test.Calc", "Test.Calc.DLQ", "Test.Calc.Events.DLQ"} {
		if got := sentArgs(t, b, name); len(got) != 0 {
			t.Errorf("%s declared with %v, want no arguments", name, got)
		}
	}
	if got := sentArgs(t, b, "Test.Calc.Events"); len(got) != 0 {
		t.Errorf("Test.Calc.Events declared with %v", got)
	}
	want := amqp.Table{"x-message-ttl": int32(5000), "x-dead-letter-exchange": "proto.bus"}
	if got := sentArgs(t, b, "Test.Calc.Retry"); !tablesEqual(got, want) {
		t.Errorf("Test.Calc.Retry declared with %v, want %v", got, want)
	}
	keys := mapsKeys(sentArgs(t, b, "Test.Calc.Events.Retry"))
	if !slices.Equal(keys, []string{"x-dead-letter-exchange", "x-message-ttl"}) {
		t.Errorf("Test.Calc.Events.Retry keys %v", keys)
	}
}

func TestQueueTypeEmptyOrOffEnvIsUnset(t *testing.T) {
	for _, raw := range []string{"", "  ", "off", "OFF"} {
		t.Setenv("PROTOBUS_QUEUE_TYPE", raw)
		if got := ConfigFromEnv().QueueType; got != "" {
			t.Errorf("%q: QueueType %q, want unset", raw, got)
		}
	}
}

func TestQueueTypeStampsEveryDurableNamedQueue(t *testing.T) {
	for _, qt := range []QueueType{QueueTypeQuorum, QueueTypeClassic} {
		t.Run(string(qt), func(t *testing.T) {
			b := fakebroker.New()
			startCalcWithEvents(t, b, fastConfig(), WithQueueType(qt))
			for _, name := range durableCalcQueues {
				if got := sentArgs(t, b, name)["x-queue-type"]; got != string(qt) {
					t.Errorf("%s: x-queue-type %v, want %s", name, got, qt)
				}
				if info, _ := b.Queue(name); info.Type != string(qt) {
					t.Errorf("%s: broker type %q", name, info.Type)
				}
			}
		})
	}
}

func TestQueueTypeKeepsTheOtherArguments(t *testing.T) {
	for _, qt := range []QueueType{QueueTypeQuorum, QueueTypeClassic} {
		t.Run(string(qt), func(t *testing.T) {
			b := fakebroker.New()
			startCalcWithEvents(t, b, fastConfig(), WithQueueType(qt),
				WithRetry(RetryPolicy{MaxRetries: 3, Delay: 5 * time.Second, MessageTTL: time.Minute}))
			if got, want := sentArgs(t, b, "Test.Calc"), (amqp.Table{"x-message-ttl": int32(60000), "x-queue-type": string(qt)}); !tablesEqual(got, want) {
				t.Errorf("main queue %v, want %v", got, want)
			}
			want := amqp.Table{"x-message-ttl": int32(5000), "x-dead-letter-exchange": "proto.bus", "x-queue-type": string(qt)}
			if got := sentArgs(t, b, "Test.Calc.Retry"); !tablesEqual(got, want) {
				t.Errorf("retry queue %v, want %v", got, want)
			}
		})
	}
}

func TestQueueTypeFromTheEnvironment(t *testing.T) {
	for _, qt := range []QueueType{QueueTypeQuorum, QueueTypeClassic} {
		t.Run(string(qt), func(t *testing.T) {
			t.Setenv("PROTOBUS_QUEUE_TYPE", " "+strings.ToUpper(string(qt))+" ")
			cfg := ConfigFromEnv()
			if cfg.QueueType != qt {
				t.Fatalf("ConfigFromEnv().QueueType = %q", cfg.QueueType)
			}
			b := fakebroker.New()
			fc := fastConfig()
			fc.QueueType = cfg.QueueType
			startCalcWithEvents(t, b, fc)
			for _, name := range durableCalcQueues {
				if got := sentArgs(t, b, name)["x-queue-type"]; got != string(qt) {
					t.Errorf("%s: x-queue-type %v, want %s", name, got, qt)
				}
			}
		})
	}
}

func TestQueueTypeOptionOverridesTheConfig(t *testing.T) {
	b := fakebroker.New()
	cfg := fastConfig()
	cfg.QueueType = QueueTypeQuorum
	startCalcWithEvents(t, b, cfg, WithQueueType(QueueTypeClassic))
	if got := sentArgs(t, b, "Test.Calc")["x-queue-type"]; got != "classic" {
		t.Fatalf("x-queue-type %v, want classic", got)
	}
}

func TestQueueTypeSurvivesReconnection(t *testing.T) {
	for _, qt := range []QueueType{QueueTypeQuorum, QueueTypeClassic} {
		t.Run(string(qt), func(t *testing.T) {
			b := fakebroker.New()
			obs, wait := reconnected(t)
			bus := dialTest(t, b, fastConfig(), obs)
			svc, err := bus.Register(&calcServiceDesc, newCalcImpl(), eventRetryOn, WithQueueType(qt))
			if err != nil {
				t.Fatal(err)
			}
			_ = Subscribe(testCtx(t), svc.Events(), func(context.Context, *testpb.Ping, EventInfo) error { return nil })
			if err := svc.Start(testCtx(t)); err != nil {
				t.Fatal(err)
			}
			before := map[string]int{}
			for _, name := range durableCalcQueues {
				before[name] = len(b.Declares(name))
			}
			b.Restart() // durable queues keep their type; a redeclare must match it
			wait()
			for _, name := range durableCalcQueues {
				d := b.Declares(name)
				if len(d) <= before[name] {
					t.Errorf("%s was not redeclared", name)
					continue
				}
				if got := d[len(d)-1]["x-queue-type"]; got != string(qt) {
					t.Errorf("%s redeclared with x-queue-type %v", name, got)
				}
			}
			if info, _ := b.Queue("Test.Calc"); info.Consumers != 1 {
				t.Fatalf("the service is not consuming again: %+v", info)
			}
		})
	}
}

func TestQueueTypeNeverStampsAnAnonymousQueue(t *testing.T) {
	for _, qt := range []QueueType{QueueTypeQuorum, QueueTypeClassic} {
		t.Run(string(qt), func(t *testing.T) {
			b := fakebroker.New()
			cfg := fastConfig()
			cfg.QueueType = qt
			bus := dialTest(t, b, cfg)
			l, err := bus.NewEventListener("", WithQueueType(qt))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = l.Close() })
			_ = Subscribe(testCtx(t), l, func(context.Context, *testpb.Ping, EventInfo) error { return nil })
			if err := l.Start(testCtx(t)); err != nil {
				t.Fatal(err)
			}
			// A call opens the reply queue; a started service its cancel queue.
			startCalc(t, bus, newCalcImpl(), WithQueueType(qt))
			if _, err := newCalcClient(bus).Add(testCtx(t), &testpb.AddRequest{A: 1, B: 2}); err != nil {
				t.Fatal(err)
			}
			anonymous := 0
			for _, name := range b.DeclaredQueues() {
				if !strings.HasPrefix(name, "amq.gen-") {
					continue
				}
				for _, args := range b.Declares(name) {
					anonymous++
					if _, ok := args["x-queue-type"]; ok {
						t.Errorf("anonymous queue %s declared with x-queue-type", name)
					}
				}
			}
			if anonymous < 3 {
				t.Fatalf("want the listener, reply and cancel queues; saw %d anonymous declares", anonymous)
			}
		})
	}
}

func TestQueueTypeOnAStandaloneNamedListener(t *testing.T) {
	b := fakebroker.New()
	bus := dialTest(t, b, fastConfig())
	l, err := bus.NewEventListener("Audit.Events", WithQueueType(QueueTypeQuorum), eventRetryOn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	_ = Subscribe(testCtx(t), l, func(context.Context, *testpb.Ping, EventInfo) error { return nil })
	if err := l.Start(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"Audit.Events", "Audit.Events.Retry", "Audit.Events.DLQ"} {
		if got := sentArgs(t, b, name)["x-queue-type"]; got != "quorum" {
			t.Errorf("%s: x-queue-type %v", name, got)
		}
	}
}

// The fake broker models RabbitMQ's equivalence check: a type-less declare is
// compared with the vhost default, so against quorum queues it is refused.
func TestQueueTypeFixesTheRestartAgainstQuorumQueues(t *testing.T) {
	b := fakebroker.New()
	startCalcWithEvents(t, b, fastConfig(), WithQueueType(QueueTypeQuorum))

	bus := dialTest(t, b, fastConfig())
	svc, err := bus.Register(&calcServiceDesc, newCalcImpl(), eventRetryOn)
	if err != nil {
		t.Fatal(err)
	}
	err = svc.Start(testCtx(t))
	var ae *amqp.Error
	if !errors.As(err, &ae) || ae.Code != amqp.PreconditionFailed || !strings.Contains(ae.Reason, "inequivalent arg 'x-queue-type'") {
		t.Fatalf("a type-less restart against quorum queues: got %v", err)
	}

	startCalcWithEvents(t, b, fastConfig(), WithQueueType(QueueTypeQuorum))
}

func TestQueueTypeRefusals(t *testing.T) {
	b := fakebroker.New()
	bus := dialTest(t, b, fastConfig())

	_, err := bus.Register(&calcServiceDesc, newCalcImpl(), WithQueueType(QueueTypeQuorum), WithMaxPriority(2))
	if !errors.Is(err, ErrInvalidQueueType) || !strings.Contains(err.Error(), "WithMaxPriority") {
		t.Errorf("quorum + max priority: %v", err)
	}

	cfg := fastConfig()
	cfg.QueueType = QueueTypeQuorum
	quorumBus := dialTest(t, b, cfg)
	if _, err := quorumBus.Register(&calcServiceDesc, newCalcImpl(), WithMaxPriority(2)); !errors.Is(err, ErrInvalidQueueType) {
		t.Errorf("quorum from the config + max priority: %v", err)
	}

	svc, err := bus.Register(&calcServiceDesc, newCalcImpl(), WithQueueType(QueueTypeClassic), WithMaxPriority(2))
	if err != nil || svc.opts.maxPriority == nil || *svc.opts.maxPriority != 2 {
		t.Errorf("classic + max priority must be allowed: %v", err)
	}

	for _, bad := range []QueueType{"stream", "Quorum", ""} {
		if _, err := bus.Register(&calcServiceDesc, newCalcImpl(), WithQueueType(bad)); !errors.Is(err, ErrInvalidQueueType) {
			t.Errorf("WithQueueType(%q): %v", bad, err)
		}
		if _, err := bus.NewEventListener("X.Events", WithQueueType(bad)); !errors.Is(err, ErrInvalidQueueType) {
			t.Errorf("listener WithQueueType(%q): %v", bad, err)
		}
	}

	// Nothing above was started: no refusal may have touched the broker.
	if slices.Contains(b.DeclaredQueues(), "Test.Calc") {
		t.Error("a refused Register declared a queue")
	}
}

func TestQueueTypeUnknownEnvFailsDial(t *testing.T) {
	t.Setenv("PROTOBUS_QUEUE_TYPE", "quorom")
	cfg := ConfigFromEnv()
	err := cfg.Validate()
	if !errors.Is(err, ErrInvalidQueueType) || !strings.Contains(err.Error(), "PROTOBUS_QUEUE_TYPE") {
		t.Fatalf("Validate: %v", err)
	}
	b := fakebroker.New()
	if _, err := Dial(testCtx(t), "amqp://fake/", WithConfig(cfg), withDialer(b.Dial)); !errors.Is(err, ErrInvalidQueueType) {
		t.Fatalf("Dial: %v", err)
	}
	if b.Dials() != 0 {
		t.Fatal("an invalid queue type must fail before connecting")
	}
}

func tablesEqual(a, b amqp.Table) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if w, ok := b[k]; !ok || w != v {
			return false
		}
	}
	return true
}

func mapsKeys(t amqp.Table) []string {
	keys := make([]string, 0, len(t))
	for k := range t {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}
