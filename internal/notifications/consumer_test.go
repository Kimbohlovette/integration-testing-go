package notifications_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/Kimbohlovette/integration-testing-go/internal/db"
	"github.com/Kimbohlovette/integration-testing-go/internal/events"
	"github.com/Kimbohlovette/integration-testing-go/internal/notifications"
	"github.com/Kimbohlovette/integration-testing-go/internal/testenv"
)

// fakeMailer records emails instead of sending them. It can also fail, like
// a mail server that is down.
type fakeMailer struct {
	mu       sync.Mutex
	sent     []notifications.Message
	attempts int
	failNext int // fail this many sends before working again
}

func (m *fakeMailer) Send(_ context.Context, msg notifications.Message) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.attempts++
	if m.failNext > 0 {
		m.failNext--
		return errors.New("mail server is down")
	}
	m.sent = append(m.sent, msg)
	return nil
}

// receipts counts the receipts sent for one order. The subject is
// "Your order <id> is confirmed".
func (m *fakeMailer) receipts(orderID string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	n := 0
	for _, msg := range m.sent {
		if fields := strings.Fields(msg.Subject); len(fields) > 2 && fields[2] == orderID {
			n++
		}
	}
	return n
}

type env struct {
	conn *amqp.Connection
	ch   *amqp.Channel // the test's own channel, to publish and to read the dead-letter queue
	pool *pgxpool.Pool
	topo notifications.Topology
	mail *fakeMailer
}

// setup gives each test a real RabbitMQ (shared container, but its own
// exchange and queue names) and its own database.
func setup(t *testing.T) env {
	t.Helper()
	conn, err := amqp.Dial(testenv.RabbitMQ(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	ch, err := conn.Channel()
	if err != nil {
		t.Fatal(err)
	}

	topo := notifications.Topology{
		Exchange: "orders-" + testenv.RandomName(),
		Queue:    "notifications-" + testenv.RandomName(),
	}
	// Declare now, so messages published before the consumer starts wait in
	// the queue instead of being dropped.
	if err := topo.Declare(ch); err != nil {
		t.Fatal(err)
	}

	pool, err := db.Open(context.Background(), testenv.NewDatabase(t), notifications.Schema)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return env{conn: conn, ch: ch, pool: pool, topo: topo, mail: &fakeMailer{}}
}

// startConsumer runs the real consumer until the test ends. The channel
// receives Run's result if it stops by itself.
func (e env) startConsumer(t *testing.T) <-chan error {
	t.Helper()
	c := &notifications.Consumer{Conn: e.conn, DB: e.pool, Mailer: e.mail, Topology: e.topo}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()
	return done
}

func (e env) publish(t *testing.T, routingKey string, body []byte) {
	t.Helper()
	err := e.ch.PublishWithContext(t.Context(), e.topo.Exchange, routingKey, false, false, amqp.Publishing{
		ContentType: "application/json",
		Body:        body,
	})
	if err != nil {
		t.Fatal(err)
	}
}

func (e env) publishEvent(t *testing.T, ev events.Event) {
	t.Helper()
	body, err := json.Marshal(ev)
	if err != nil {
		t.Fatal(err)
	}
	e.publish(t, ev.Type, body)
}

func placed(orderID string) events.Event {
	ev := events.New(events.OrderPlaced, orderID, time.Now())
	ev.Email, ev.Item, ev.Quantity = "user-7@example.com", "apple", 1
	return ev
}

// Brokers deliver at least once, so the same event can come twice. To prove
// the second copy did nothing, we need to know the consumer got past it: we
// publish a marker after it and wait for the marker's email.
func TestSameEventTwiceSendsOneEmail(t *testing.T) {
	e := setup(t)
	e.startConsumer(t)

	order := placed("ord_1")
	e.publishEvent(t, order)
	e.publishEvent(t, order) // the same event, delivered again
	e.publishEvent(t, placed("marker"))

	testenv.WaitFor(t, func() bool { return e.mail.receipts("marker") == 1 })
	if n := e.mail.receipts("ord_1"); n != 1 {
		t.Fatalf("sent %d receipts for ord_1, want 1", n)
	}
}

// A message we can't read must not block the queue. It goes to the
// dead-letter queue, and the next message still gets through.
func TestUnreadableMessageGoesToTheDeadLetterQueue(t *testing.T) {
	e := setup(t)
	e.startConsumer(t)

	e.publish(t, events.OrderPlaced, []byte("this is not json"))
	e.publishEvent(t, placed("ord_2"))

	testenv.WaitFor(t, func() bool { return e.mail.receipts("ord_2") == 1 })

	var deadLetter string
	testenv.WaitFor(t, func() bool {
		msg, ok, err := e.ch.Get(e.topo.DeadLetterQueue(), true)
		if err != nil {
			t.Fatal(err)
		}
		deadLetter = string(msg.Body)
		return ok
	})
	if deadLetter != "this is not json" {
		t.Fatalf("dead-letter queue has %q", deadLetter)
	}
}

// If the consumer crashes before it finishes, the message must come back.
// That only works because the consumer acknowledges after the work is done.
func TestCrashHalfwayTheMessageComesBack(t *testing.T) {
	e := setup(t)
	e.mail.failNext = 1 // the mail server is down for the first try

	first := e.startConsumer(t)
	e.publishEvent(t, placed("ord_3"))
	select {
	case err := <-first:
		if err == nil {
			t.Fatal("the consumer stopped without an error")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the consumer did not stop when sending failed")
	}

	// A restarted consumer gets the same message again.
	e.startConsumer(t)
	testenv.WaitFor(t, func() bool { return e.mail.receipts("ord_3") == 1 })

	e.mail.mu.Lock()
	defer e.mail.mu.Unlock()
	if e.mail.attempts != 2 {
		t.Fatalf("tried to send %d times, want 2", e.mail.attempts)
	}
}

// Events can arrive out of order. If the cancellation comes first, the
// customer must not get a receipt for a cancelled order.
func TestCancelledBeforePlacedSendsNoReceipt(t *testing.T) {
	e := setup(t)
	e.startConsumer(t)

	e.publishEvent(t, events.New(events.OrderCancelled, "ord_4", time.Now()))
	e.publishEvent(t, placed("ord_4"))
	e.publishEvent(t, placed("marker"))

	testenv.WaitFor(t, func() bool { return e.mail.receipts("marker") == 1 })
	if n := e.mail.receipts("ord_4"); n != 0 {
		t.Fatalf("sent %d receipts for a cancelled order, want 0", n)
	}
}

// A newer version of orders may add fields or new event types. They aren't
// broken: they must be handled or skipped, not dead-lettered.
func TestNewFieldsAndTypesFromANewerProducer(t *testing.T) {
	e := setup(t)
	e.startConsumer(t)

	e.publish(t, "order.placed", []byte(`{"id": "evt_new", "type": "order.placed", "order_id": "ord_5",
		"email": "user-7@example.com", "item": "apple", "quantity": 1, "gift_wrap": true}`))
	e.publish(t, "order.shipped", []byte(`{"id": "evt_ship", "type": "order.shipped", "order_id": "ord_5"}`))
	e.publishEvent(t, placed("marker"))

	testenv.WaitFor(t, func() bool { return e.mail.receipts("marker") == 1 })
	if n := e.mail.receipts("ord_5"); n != 1 {
		t.Fatalf("sent %d receipts for ord_5, want 1", n)
	}
	if _, ok, err := e.ch.Get(e.topo.DeadLetterQueue(), true); err != nil || ok {
		t.Fatalf("something went to the dead-letter queue (err %v)", err)
	}
}
