// Package store creates notifications from events and delivers them.
package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"goflow/contracts/events"
	"goflow/pkg/messaging"
	"goflow/pkg/worker"
	"goflow/services/notification/internal/domain"
	"goflow/services/notification/internal/provider"
	"goflow/services/notification/internal/templates"
)

var notifications = promauto.NewCounterVec(prometheus.CounterOpts{Name: "goflow_notifications_total", Help: "Notifications that reached a status."}, []string{"channel", "status"})

const (
	maxAttempts = 5
	// recipientWait is how long an email waits for OrderCreated. Payments come from
	// another topic and may overtake it while that one is stalled.
	recipientWait = time.Hour
	lease         = 30 * time.Second
)

// Store is the notification database.
type Store struct {
	notifications *mongo.Collection
	recipients    *mongo.Collection
	outbox        *messaging.Outbox
	providers     map[domain.Channel]provider.Provider
	retryBase     time.Duration
	wake          chan struct{}
	log           *slog.Logger
}

// recipient remembers whom to notify about an order. It comes from
// OrderCreated, the only event that carries the address.
type recipient struct {
	OrderID    string    `bson:"_id"`
	CustomerID string    `bson:"customerId"`
	Email      string    `bson:"email"`
	CreatedAt  time.Time `bson:"createdAt"`
}

type record struct {
	domain.Notification `bson:",inline"`
	Origin              messaging.Origin `bson:"origin"`
}

// New creates the indexes. The unique one prevents duplicate notifications even
// when an outcome is announced again under a new event ID.
func New(ctx context.Context, db *mongo.Database, outbox *messaging.Outbox, providers map[domain.Channel]provider.Provider, retryBase time.Duration, log *slog.Logger) (*Store, error) {
	s := &Store{notifications: db.Collection("notifications"), recipients: db.Collection("recipients"), outbox: outbox,
		providers: providers, retryBase: retryBase, wake: make(chan struct{}, 1), log: log}
	_, err := s.notifications.Indexes().CreateMany(ctx, []mongo.IndexModel{
		{Keys: bson.D{{Key: "orderId", Value: 1}, {Key: "templateId", Value: 1}, {Key: "channel", Value: 1}}, Options: options.Index().SetUnique(true)},
		{Keys: bson.D{{Key: "customerId", Value: 1}, {Key: "_id", Value: -1}}},
		{Keys: bson.D{{Key: "nextAttemptAt", Value: 1}}, Options: options.Index().SetSparse(true)},
	})
	if err != nil {
		return nil, fmt.Errorf("notification indexes: %w", err)
	}
	return s, nil
}

// Handlers returns the events this service reacts to.
func (s *Store) Handlers() map[string]messaging.Handler {
	h := map[string]messaging.Handler{events.OrderCreated: messaging.Handle(s.remember)}
	for eventType := range domain.TemplateFor {
		h[eventType] = s.notify
	}
	return h
}

func (s *Store) remember(ctx context.Context, p events.OrderCreatedPayload) error {
	_, err := s.recipients.InsertOne(ctx, recipient{OrderID: p.OrderID, CustomerID: p.CustomerID, Email: p.CustomerEmail, CreatedAt: time.Now()})
	return err
}

func (s *Store) notify(ctx context.Context, e events.Envelope) error {
	var p struct { // covers order outcomes and payments
		OrderID, CustomerID, Currency, Reason string
		Amount, TotalAmount                   int64
	}
	if err := json.Unmarshal(e.Payload, &p); err != nil {
		return messaging.Permanent(fmt.Errorf("decode %s payload: %w", e.EventType, err))
	}
	templateID := domain.TemplateFor[e.EventType]
	subject, body, err := templates.Render(templateID, templates.Data{OrderID: p.OrderID, Amount: max(p.Amount, p.TotalAmount), Currency: p.Currency, Reason: p.Reason})
	if err != nil {
		return messaging.Permanent(err)
	}

	for _, channel := range []domain.Channel{domain.Email, domain.InApp} {
		n, err := s.notifications.CountDocuments(ctx, bson.M{"orderId": p.OrderID, "templateId": templateID, "channel": channel})
		if err != nil {
			return err
		}
		if n > 0 {
			continue // announced before under another event ID
		}
		now := time.Now().UTC().Truncate(time.Millisecond)
		note := domain.Notification{ID: uuid.Must(uuid.NewV7()).String(), CustomerID: p.CustomerID, OrderID: p.OrderID, EventID: e.EventID, Channel: channel,
			TemplateID: templateID, Subject: subject, Body: body, Status: domain.Pending, NextAttemptAt: &now, CreatedAt: now, UpdatedAt: now}
		if _, err := s.notifications.InsertOne(ctx, record{note, messaging.OriginOf(ctx)}); err != nil {
			return err
		}
		if err := s.outbox.Add(ctx, announce(events.NotificationRequested, note)); err != nil {
			return err
		}
		messaging.AfterCommit(ctx, func() {
			notifications.WithLabelValues(string(channel), string(note.Status)).Inc()
			worker.Wake(s.wake)
		})
	}
	return nil
}

func announce(eventType string, n domain.Notification) events.Event {
	return events.Event{Type: eventType, AggregateType: "notification", AggregateID: n.ID, Payload: events.NotificationPayload{
		NotificationID: n.ID, OrderID: n.OrderID, Channel: string(n.Channel), TemplateID: n.TemplateID, Reason: n.LastError}}
}

var (
	errNoRecipient = errors.New("the order's recipient is not known yet")
	errBadAddress  = errors.New("invalid email address")
)

// address fills in where an email goes. It happens on delivery, so that an
// address that is not known yet delays only this message.
func (s *Store) address(ctx context.Context, n *domain.Notification) error {
	if n.Channel != domain.Email {
		return nil
	}
	var to recipient
	err := s.recipients.FindOne(ctx, bson.M{"_id": n.OrderID}).Decode(&to)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return errNoRecipient
	}
	if err == nil && !domain.ValidEmail(to.Email) {
		err = errBadAddress
	}
	n.Destination = to.Email
	return err
}

// Run delivers pending notifications with a few workers.
func (s *Store) Run(ctx context.Context) error {
	const workers = 4
	done := make(chan error, workers)
	for range workers {
		go func() {
			done <- worker.Loop(ctx, s.log, "notification delivery", 500*time.Millisecond, s.wake, s.DeliverNext)
		}()
	}
	for range workers {
		<-done
	}
	return nil
}

// DeliverNext claims one due notification. The claim is a lease: if this
// process dies, the notification is due again and may be sent a second time.
func (s *Store) DeliverNext(ctx context.Context) (more bool, err error) {
	var n record
	err = s.notifications.FindOneAndUpdate(ctx, bson.M{"nextAttemptAt": bson.M{"$lte": time.Now()}},
		bson.M{"$set": bson.M{"status": domain.Processing, "nextAttemptAt": time.Now().Add(lease)}, "$inc": bson.M{"attemptCount": 1}},
		options.FindOneAndUpdate().SetSort(bson.D{{Key: "nextAttemptAt", Value: 1}}).SetReturnDocument(options.After)).Decode(&n)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(n.Origin.Context(ctx)), lease-5*time.Second)
	defer cancel()
	p := s.providers[n.Channel]
	sendErr := s.address(ctx, &n.Notification)
	if sendErr == nil {
		sendErr = p.Send(ctx, n.Notification)
	}

	claim := n.AttemptCount
	set, unset, outcome := bson.M{"updatedAt": time.Now(), "destination": n.Destination}, bson.M{}, ""
	switch {
	case errors.Is(sendErr, errNoRecipient) && time.Since(n.CreatedAt) < recipientWait:
		n.Status = domain.Pending // not an attempt: nothing was sent
		set["attemptCount"], set["lastError"], set["nextAttemptAt"] = claim-1, sendErr.Error(), time.Now().Add(5*s.retryBase)
	case sendErr == nil:
		n.Status, n.LastError, outcome = domain.Sent, "", events.NotificationSent
		set["provider"], unset["lastError"], unset["nextAttemptAt"] = p.Name(), "", ""
	case n.AttemptCount >= maxAttempts, errors.Is(sendErr, errNoRecipient), errors.Is(sendErr, errBadAddress):
		n.Status, n.LastError, outcome = domain.Failed, sendErr.Error(), events.NotificationFailed
		set["lastError"], unset["nextAttemptAt"] = n.LastError, ""
		s.log.ErrorContext(ctx, "notification failed for good", "notification_id", n.ID, "order_id", n.OrderID, "attempts", n.AttemptCount, "error", sendErr)
	default:
		n.Status = domain.Pending
		set["lastError"], set["nextAttemptAt"] = sendErr.Error(), time.Now().Add(worker.Backoff(n.AttemptCount-1, s.retryBase, time.Minute))
		s.log.WarnContext(ctx, "notification attempt failed; will retry", "notification_id", n.ID, "order_id", n.OrderID, "attempt", n.AttemptCount, "error", sendErr)
	}
	set["status"] = n.Status
	update := bson.M{"$set": set}
	if len(unset) > 0 {
		update["$unset"] = unset
	}
	err = s.outbox.InTx(ctx, func(ctx context.Context) error {
		res, err := s.notifications.UpdateOne(ctx, bson.M{"_id": n.ID, "attemptCount": claim}, update)
		if err != nil || res.MatchedCount == 0 || outcome == "" {
			return err
		}
		messaging.AfterCommit(ctx, func() { notifications.WithLabelValues(string(n.Channel), string(n.Status)).Inc() })
		return s.outbox.Add(ctx, announce(outcome, n.Notification))
	})
	return true, err
}

// List returns a customer's notifications, newest first.
func (s *Store) List(ctx context.Context, customerID, before string, limit int) ([]domain.Notification, error) {
	filter := bson.M{}
	if customerID != "" {
		filter["customerId"] = customerID
	}
	if before != "" {
		filter["_id"] = bson.M{"$lt": before}
	}
	cursor, err := s.notifications.Find(ctx, filter, options.Find().SetSort(bson.D{{Key: "_id", Value: -1}}).SetLimit(int64(limit)))
	if err != nil {
		return nil, err
	}
	var out []domain.Notification
	return out, cursor.All(ctx, &out)
}
