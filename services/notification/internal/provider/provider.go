// Package provider delivers notifications.
package provider

import (
	"context"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"goflow/services/notification/internal/domain"
)

// Provider hands one notification over. It may be called again for the same
// notification after a crash and should use its ID to avoid sending twice.
type Provider interface {
	Name() string
	Send(ctx context.Context, n domain.Notification) error
}

// LocalEmail is for development: it records emails in the database and sends
// nothing. SENT with this provider means "recorded", not "delivered".
type LocalEmail struct{ emails *mongo.Collection }

// NewLocalEmail records into the recorded_emails collection.
func NewLocalEmail(db *mongo.Database) LocalEmail {
	return LocalEmail{db.Collection("recorded_emails")}
}

// Name identifies the provider in the notification.
func (LocalEmail) Name() string { return "local-recorder" }

// Send records n once.
func (p LocalEmail) Send(ctx context.Context, n domain.Notification) error {
	_, err := p.emails.UpdateByID(ctx, n.ID, bson.M{"$setOnInsert": bson.M{"to": n.Destination, "subject": n.Subject, "body": n.Body}}, options.UpdateOne().SetUpsert(true))
	return err
}

// InApp needs no transport: customers read the stored notification itself.
type InApp struct{}

// Name identifies the provider in the notification.
func (InApp) Name() string { return "in-app" }

// Send does nothing.
func (InApp) Send(context.Context, domain.Notification) error { return nil }
