package provider

import (
	"context"
	"errors"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// Scenarios of the simulator.
const (
	ByAmount    = "by-amount"   // pick one of the others by the last two digits of the amount
	Success     = "success"     // any other ending
	Decline     = "decline"     // ..01
	Unavailable = "unavailable" // ..02: the first two authorizations are refused, then it works
	Timeout     = "timeout"     // ..03: authorizes, but the first answer never arrives
	Ambiguous   = "ambiguous"   // ..04: captures, but reports an error, and so does the next lookup
)

// Scenarios lists the accepted settings, default first.
var Scenarios = []string{ByAmount, Success, Decline, Unavailable, Timeout, Ambiguous}

var errLostAnswer = errors.New("connection to the provider was lost")

// Simulator behaves like a remote provider with its own books. The books are a
// separate collection that the rest of the service never reads, so the
// simulated provider "remembers" charges across restarts, as a real one would.
type Simulator struct {
	books    *mongo.Collection
	scenario string
}

var _ Provider = (*Simulator)(nil)

// NewSimulator plays one scenario for every payment.
func NewSimulator(db *mongo.Database, scenario string) *Simulator {
	return &Simulator{books: db.Collection("simulated_provider"), scenario: scenario}
}

type entry struct {
	State          State `bson:"state"`
	Amount         int64 `bson:"amount"`
	Authorizations int   `bson:"authorizations"`
	Captures       int   `bson:"captures"`
	Lookups        int   `bson:"lookups"`
}

func (e entry) charge(key string) Charge {
	c := Charge{State: e.State, Reference: "sim_" + key}
	if e.State == Declined {
		c.Reason = "card declined"
	}
	return c
}

func (s *Simulator) scenarioFor(amount int64) string {
	if s.scenario != ByAmount {
		return s.scenario
	}
	switch amount % 100 {
	case 1:
		return Decline
	case 2:
		return Unavailable
	case 3:
		return Timeout
	case 4:
		return Ambiguous
	}
	return Success
}

func (s *Simulator) update(ctx context.Context, filter, update any, upsert bool) (e entry, err error) {
	err = s.books.FindOneAndUpdate(ctx, filter, update, options.FindOneAndUpdate().SetUpsert(upsert).SetReturnDocument(options.After)).Decode(&e)
	return e, err
}

// Authorize sets money aside.
func (s *Simulator) Authorize(ctx context.Context, key string, amount int64, _ string) (Charge, error) {
	e, err := s.update(ctx, bson.M{"_id": key}, bson.M{"$inc": bson.M{"authorizations": 1}, "$setOnInsert": bson.M{"state": Unknown, "amount": amount}}, true)
	if err != nil {
		return Charge{}, err
	}
	if e.State != Unknown {
		return e.charge(key), nil // repeated request
	}
	scenario := s.scenarioFor(amount)
	if scenario == Unavailable && e.Authorizations <= 2 {
		return Charge{}, ErrUnavailable
	}
	next := Authorized
	if scenario == Decline {
		next = Declined
	}
	if e, err = s.update(ctx, bson.M{"_id": key}, bson.M{"$set": bson.M{"state": next}}, false); err != nil {
		return Charge{}, err
	}
	if scenario == Timeout {
		<-ctx.Done()
		return Charge{}, ctx.Err()
	}
	return e.charge(key), nil
}

// Capture takes the authorized money.
func (s *Simulator) Capture(ctx context.Context, key string) (Charge, error) {
	e, err := s.update(ctx, bson.M{"_id": key, "state": Authorized}, bson.M{"$set": bson.M{"state": Captured}, "$inc": bson.M{"captures": 1}}, false)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return s.read(ctx, key) // repeated request
	}
	if err != nil {
		return Charge{}, err
	}
	if s.scenarioFor(e.Amount) == Ambiguous {
		return Charge{}, errLostAnswer
	}
	return e.charge(key), nil
}

// Refund returns captured money.
func (s *Simulator) Refund(ctx context.Context, key string) (Charge, error) {
	e, err := s.update(ctx, bson.M{"_id": key, "state": Captured}, bson.M{"$set": bson.M{"state": Refunded, "refundedAt": time.Now()}}, false)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return s.read(ctx, key)
	}
	return e.charge(key), err
}

// Lookup reports the current state without changing it.
func (s *Simulator) Lookup(ctx context.Context, key string) (Charge, error) {
	e, err := s.update(ctx, bson.M{"_id": key}, bson.M{"$inc": bson.M{"lookups": 1}}, false)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return Charge{State: Unknown}, nil
	}
	if err != nil {
		return Charge{}, err
	}
	if s.scenarioFor(e.Amount) == Ambiguous && e.Lookups == 1 {
		return Charge{}, errLostAnswer
	}
	return e.charge(key), nil
}

func (s *Simulator) read(ctx context.Context, key string) (Charge, error) {
	var e entry
	err := s.books.FindOne(ctx, bson.M{"_id": key}).Decode(&e)
	return e.charge(key), err
}
