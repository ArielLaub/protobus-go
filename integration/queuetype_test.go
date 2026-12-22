package integration_test

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	protobus "github.com/ArielLaub/protobus-go/v2"
	"github.com/ArielLaub/protobus-go/v2/internal/brokertest"
	"github.com/ArielLaub/protobus-go/v2/internal/gentest"
	"github.com/ArielLaub/protobus-go/v2/pbtypes"
)

// WithQueueType against a real broker, on a vhost of the test's own whose
// default queue type is classic (the RabbitMQ default).
//
// The regression this pins: queues created quorum, services declaring without
// x-queue-type, and RabbitMQ refusing every restart with 406 "inequivalent arg
// 'x-queue-type'". With QueueTypeQuorum the same restart redeclares cleanly,
// and RPC, retry and events keep working on quorum queues. Mirrors
// test/integration/queue_type.test.ts of the TypeScript port.

var durableQueues = []string{
	"GenTest.Calc", "GenTest.Calc.Retry", "GenTest.Calc.DLQ",
	"GenTest.Calc.Events", "GenTest.Calc.Events.Retry", "GenTest.Calc.Events.DLQ",
}

type queueTypeService struct {
	bus            *protobus.Bus
	svc            *protobus.Service
	events         chan string
	eventFailsLeft atomic.Int32
}

func startQueueTypeService(t *testing.T, url string, opts ...protobus.ServiceOption) (*queueTypeService, error) {
	t.Helper()
	bus := dial(t, url)
	opts = append([]protobus.ServiceOption{
		protobus.WithRetry(protobus.RetryPolicy{MaxRetries: 3, Delay: 200 * time.Millisecond}),
		protobus.WithEventRetry(protobus.EventRetryPolicy{MaxRetries: 2, Delay: 200 * time.Millisecond}),
	}, opts...)
	svc, err := gentest.RegisterCalcServer(bus, newCalc(), opts...)
	if err != nil {
		return nil, err
	}
	s := &queueTypeService{bus: bus, svc: svc, events: make(chan string, 8)}
	err = protobus.Subscribe(ctx(t), svc.Events(), func(_ context.Context, p *gentest.Ping, _ protobus.EventInfo) error {
		if s.eventFailsLeft.Add(-1) >= 0 {
			return errors.New("event transient")
		}
		s.events <- p.Id
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.Start(ctx(t)); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *queueTypeService) stop(t *testing.T) {
	t.Helper()
	if err := s.bus.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestQuorumQueuesServeRPCRetryAndEvents(t *testing.T) {
	vh := brokertest.Require(t).NewVHost(t)
	s, err := startQueueTypeService(t, vh.URL(), protobus.WithQueueType(protobus.QueueTypeQuorum))
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range durableQueues {
		q, ok := vh.Queue(name)
		if !ok || q.Type != "quorum" || q.Arguments["x-queue-type"] != "quorum" {
			t.Errorf("%s: %+v", name, q)
		}
	}

	client := gentest.NewCalcClient(s.bus)
	if out, err := client.Add(ctx(t), &gentest.AddRequest{A: 1, B: 2}); err != nil || out.Sum != 3 {
		t.Fatalf("rpc: %v %v", out, err)
	}
	// Two failures climb the .Retry ladder (TTL + dead-letter on a quorum queue) and succeed.
	out, err := client.Fail(ctx(t), &gentest.FailRequest{Mode: "transient", Message: "flaky", SucceedAfter: 2})
	if err != nil || out.Sum != 2 {
		t.Fatalf("request retry ladder: %v %v", out, err)
	}

	s.eventFailsLeft.Store(1)
	if err := s.bus.PublishEvent(ctx(t), &gentest.Ping{Id: "hello", N: pbtypes.BigintFromUint64(1)}); err != nil {
		t.Fatal(err)
	}
	select {
	case id := <-s.events:
		if id != "hello" {
			t.Fatalf("event %q", id)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the event never came back through the event retry ladder")
	}
	if s.eventFailsLeft.Load() >= 0 {
		t.Fatal("the event handler never failed, so the ladder was not climbed")
	}

	// A restart redeclares every queue without a 406.
	s.stop(t)
	again, err := startQueueTypeService(t, vh.URL(), protobus.WithQueueType(protobus.QueueTypeQuorum))
	if err != nil {
		t.Fatalf("restart: %v", err)
	}
	if q, _ := vh.Queue("GenTest.Calc"); q.Type != "quorum" {
		t.Fatalf("after restart: %+v", q)
	}
	again.stop(t)
}

func TestTypelessRestartAgainstQuorumQueuesIsRefusedAndQuorumFixesIt(t *testing.T) {
	vh := brokertest.Require(t).NewVHost(t)
	s, err := startQueueTypeService(t, vh.URL(), protobus.WithQueueType(protobus.QueueTypeQuorum))
	if err != nil {
		t.Fatal(err)
	}
	s.stop(t)

	// The vhost default is classic: a declare without x-queue-type is refused.
	_, err = startQueueTypeService(t, vh.URL())
	var ae *amqp.Error
	if !errors.As(err, &ae) || ae.Code != amqp.PreconditionFailed || !strings.Contains(ae.Reason, "inequivalent arg 'x-queue-type'") {
		t.Fatalf("type-less restart: %v", err)
	}

	ok, err := startQueueTypeService(t, vh.URL(), protobus.WithQueueType(protobus.QueueTypeQuorum))
	if err != nil {
		t.Fatalf("quorum restart: %v", err)
	}
	ok.stop(t)
}

func TestUnsetQueueTypeKeepsTheVhostDefault(t *testing.T) {
	vh := brokertest.Require(t).NewVHost(t)
	s, err := startQueueTypeService(t, vh.URL())
	if err != nil {
		t.Fatal(err)
	}
	defer s.stop(t)
	for _, name := range []string{"GenTest.Calc", "GenTest.Calc.DLQ"} {
		q, _ := vh.Queue(name)
		if q.Type != "classic" {
			t.Errorf("%s type %q", name, q.Type)
		}
		// RabbitMQ 4.x records the vhost default it applied as x-queue-type;
		// everything else must be what 2.0.0 sent (nothing). What the client
		// SENDS is pinned in queuetype_test.go against the fake broker.
		delete(q.Arguments, "x-queue-type")
		if len(q.Arguments) != 0 {
			t.Errorf("%s arguments %v", name, q.Arguments)
		}
	}
}
