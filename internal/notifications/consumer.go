// Package notifications reads order events from RabbitMQ and sends the
// customer a receipt email when an order is placed.
package notifications

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"

	"github.com/jackc/pgx/v5/pgxpool"
	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/Kimbohlovette/integration-testing-go/internal/events"
)

// Schema creates the tables the consumer needs.
//
//go:embed schema.sql
var Schema string

// Topology names the exchange and queue the consumer uses. Tests give each
// test its own names, so tests don't receive each other's messages.
type Topology struct {
	Exchange string // where events are published
	Queue    string // our queue
}

// DefaultTopology is what production uses.
func DefaultTopology() Topology {
	return Topology{Exchange: events.DefaultExchange, Queue: "notifications"}
}

// DeadLetterQueue is where messages we can't read end up, so a human can
// look at them later.
func (t Topology) DeadLetterQueue() string { return t.Queue + ".dead-letter" }

func (t Topology) deadLetterExchange() string { return t.Queue + ".dlx" }

// Declare creates the exchanges and queues if they don't exist yet.
func (t Topology) Declare(ch *amqp.Channel) error {
	if err := events.DeclareExchange(ch, t.Exchange); err != nil {
		return err
	}
	if err := ch.ExchangeDeclare(t.deadLetterExchange(), "fanout", true, false, false, false, nil); err != nil {
		return err
	}
	if _, err := ch.QueueDeclare(t.DeadLetterQueue(), true, false, false, false, nil); err != nil {
		return err
	}
	if err := ch.QueueBind(t.DeadLetterQueue(), "", t.deadLetterExchange(), false, nil); err != nil {
		return err
	}
	// A message we reject without requeueing goes to the dead-letter exchange.
	args := amqp.Table{"x-dead-letter-exchange": t.deadLetterExchange()}
	if _, err := ch.QueueDeclare(t.Queue, true, false, false, false, args); err != nil {
		return err
	}
	return ch.QueueBind(t.Queue, "order.*", t.Exchange, false, nil)
}

// Consumer handles order events one at a time.
type Consumer struct {
	Conn     *amqp.Connection
	DB       *pgxpool.Pool
	Mailer   Mailer
	Topology Topology
	Log      *slog.Logger
}

// Run reads messages until ctx is cancelled. If handling a message fails,
// Run stops and returns the error without acknowledging the message. The
// broker then gives that message to the next consumer, so nothing is lost.
// In production, main() exits and the container restarts.
func (c *Consumer) Run(ctx context.Context) error {
	ch, err := c.Conn.Channel()
	if err != nil {
		return err
	}
	defer ch.Close()
	if err := c.Topology.Declare(ch); err != nil {
		return fmt.Errorf("declare queues: %w", err)
	}
	// Take one message at a time. That keeps them in order.
	if err := ch.Qos(1, 0, false); err != nil {
		return err
	}
	deliveries, err := ch.Consume(c.Topology.Queue, "", false, false, false, false, nil)
	if err != nil {
		return err
	}
	for {
		select {
		case <-ctx.Done():
			return nil
		case d, ok := <-deliveries:
			if !ok {
				return errors.New("rabbitmq closed the channel")
			}
			if err := c.handle(ctx, d); err != nil {
				return err
			}
		}
	}
}

func (c *Consumer) handle(ctx context.Context, d amqp.Delivery) error {
	e, ok := parse(d.Body)
	if !ok {
		c.log().Warn("cannot read message, moving it to the dead-letter queue", "body", string(d.Body))
		return d.Nack(false, false) // false: don't requeue, dead-letter it
	}

	var err error
	switch e.Type {
	case events.OrderPlaced:
		err = c.sendReceipt(ctx, e)
	case events.OrderCancelled:
		_, err = c.DB.Exec(ctx, `INSERT INTO cancelled_orders (order_id) VALUES ($1) ON CONFLICT DO NOTHING`, e.OrderID)
	default:
		// A type we don't know, probably from a newer version of orders.
		// It isn't broken, so skip it instead of dead-lettering it.
		c.log().Info("skipping unknown event type", "type", e.Type)
	}
	if err != nil {
		return fmt.Errorf("handle %s %s: %w", e.Type, e.ID, err)
	}
	// Acknowledge only after the work is done.
	return d.Ack(false)
}

// parse reads an event. Unknown fields are ignored, so events from a newer
// producer with extra fields still parse.
func parse(body []byte) (events.Event, bool) {
	var e events.Event
	if err := json.Unmarshal(body, &e); err != nil {
		return e, false
	}
	if e.ID == "" || e.Type == "" || e.OrderID == "" {
		return e, false
	}
	if e.Type == events.OrderPlaced && e.Email == "" {
		return e, false
	}
	return e, true
}

// sendReceipt sends one receipt per order, and none for cancelled orders.
// The receipt row and the email are in one transaction: if sending fails,
// the row is rolled back and the redelivered message tries again.
func (c *Consumer) sendReceipt(ctx context.Context, e events.Event) error {
	tx, err := c.DB.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(context.WithoutCancel(ctx)) //nolint:errcheck // nothing to do if rollback fails

	var cancelled bool
	err = tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM cancelled_orders WHERE order_id = $1)`, e.OrderID).Scan(&cancelled)
	if err != nil {
		return err
	}
	if cancelled {
		return tx.Commit(ctx)
	}

	tag, err := tx.Exec(ctx, `INSERT INTO receipts (order_id, event_id) VALUES ($1, $2) ON CONFLICT DO NOTHING`, e.OrderID, e.ID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return tx.Commit(ctx) // already sent: this message is a duplicate
	}

	err = c.Mailer.Send(ctx, Message{
		To:      e.Email,
		Subject: "Your order " + e.OrderID + " is confirmed",
		Body:    fmt.Sprintf("Thank you for your order of %d x %s.\nOrder number: %s", e.Quantity, e.Item, e.OrderID),
	})
	if err != nil {
		return fmt.Errorf("send email: %w", err)
	}
	return tx.Commit(ctx)
}

func (c *Consumer) log() *slog.Logger {
	if c.Log == nil {
		return slog.New(slog.DiscardHandler)
	}
	return c.Log
}
