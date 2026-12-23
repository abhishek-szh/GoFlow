// Package identity manages customer accounts and sessions.
package identity

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net/mail"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"golang.org/x/crypto/bcrypt"

	"goflow/pkg/auth"
)

// Errors callers can act on.
var (
	ErrInvalid     = errors.New("invalid account")
	ErrEmailTaken  = errors.New("the email address is already registered")
	ErrCredentials = errors.New("wrong email or password")
	ErrSession     = errors.New("the refresh token is invalid or expired")
)

const refreshTTL = 14 * 24 * time.Hour

// User is a customer or administrator.
type User struct {
	ID           string    `json:"id" bson:"_id"`
	Email        string    `json:"email" bson:"email"`
	Name         string    `json:"name" bson:"name"`
	Role         auth.Role `json:"role" bson:"role"`
	PasswordHash []byte    `json:"-" bson:"passwordHash"`
	CreatedAt    time.Time `json:"createdAt" bson:"createdAt"`
}

// Tokens is what a client needs to stay signed in.
type Tokens struct {
	AccessToken  string `json:"accessToken"`
	TokenType    string `json:"tokenType"`
	ExpiresIn    int    `json:"expiresIn"` // seconds
	RefreshToken string `json:"refreshToken"`
}

// session is one refresh token. Only its hash is stored. Tokens that descend
// from one sign-in share a family.
type session struct {
	ID        string     `bson:"_id"`
	Family    string     `bson:"family"`
	UserID    string     `bson:"userId"`
	ExpiresAt time.Time  `bson:"expiresAt"`
	UsedAt    *time.Time `bson:"usedAt,omitempty"`
}

// Service is the account store.
type Service struct {
	users, sessions *mongo.Collection
	signer          *auth.Signer
	accessTTL       time.Duration
	cost            int
	dummyHash       []byte
}

// New creates the indexes. cost is the bcrypt cost.
func New(ctx context.Context, db *mongo.Database, signer *auth.Signer, accessTTL time.Duration, cost int) (*Service, error) {
	s := &Service{users: db.Collection("users"), sessions: db.Collection("sessions"), signer: signer, accessTTL: accessTTL, cost: cost}
	var err error
	if s.dummyHash, err = bcrypt.GenerateFromPassword([]byte("no such user"), cost); err != nil {
		return nil, err
	}
	_, err = s.users.Indexes().CreateOne(ctx, mongo.IndexModel{Keys: bson.D{{Key: "email", Value: 1}}, Options: options.Index().SetUnique(true)})
	if err == nil {
		_, err = s.sessions.Indexes().CreateMany(ctx, []mongo.IndexModel{
			{Keys: bson.D{{Key: "family", Value: 1}}},
			{Keys: bson.D{{Key: "expiresAt", Value: 1}}, Options: options.Index().SetExpireAfterSeconds(0)},
		})
	}
	if err != nil {
		return nil, fmt.Errorf("identity indexes: %w", err)
	}
	return s, nil
}

func normalize(email string) string { return strings.ToLower(strings.TrimSpace(email)) }

// Register creates an account.
func (s *Service) Register(ctx context.Context, email, name, password string, role auth.Role) (User, error) {
	email = normalize(email)
	if a, err := mail.ParseAddress(email); err != nil || a.Address != email || len(email) > 254 {
		return User{}, fmt.Errorf("%w: the email address is not valid", ErrInvalid)
	}
	if name == "" || len(name) > 200 {
		return User{}, fmt.Errorf("%w: name must have 1 to 200 characters", ErrInvalid)
	}
	if len(password) < 12 || len(password) > 72 { // bcrypt ignores everything after 72 bytes
		return User{}, fmt.Errorf("%w: password must have 12 to 72 bytes", ErrInvalid)
	}
	hash, err := bcrypt.GenerateFromPassword([]byte(password), s.cost)
	if err != nil {
		return User{}, err
	}
	u := User{ID: uuid.NewString(), Email: email, Name: name, Role: role, PasswordHash: hash, CreatedAt: time.Now().UTC().Truncate(time.Millisecond)}
	_, err = s.users.InsertOne(ctx, u)
	if mongo.IsDuplicateKeyError(err) {
		return User{}, ErrEmailTaken
	}
	return u, err
}

// EnsureAdmin creates the administrator if the address is new. An existing
// administrator keeps their password; a customer is never promoted silently.
func (s *Service) EnsureAdmin(ctx context.Context, log *slog.Logger, email, password string) error {
	_, err := s.Register(ctx, email, "Administrator", password, auth.Admin)
	if !errors.Is(err, ErrEmailTaken) {
		return err
	}
	var u User
	if err := s.users.FindOne(ctx, bson.M{"email": normalize(email)}).Decode(&u); err != nil {
		return err
	}
	if u.Role != auth.Admin {
		return errors.New("ADMIN_EMAIL belongs to a customer account; use another address")
	}
	if bcrypt.CompareHashAndPassword(u.PasswordHash, []byte(password)) != nil {
		log.WarnContext(ctx, "ADMIN_PASSWORD is not the administrator's current password; the stored one still applies")
	}
	return nil
}

// Login checks a password and starts a session. Unknown addresses take as long
// as wrong passwords, so timing does not reveal who has an account.
func (s *Service) Login(ctx context.Context, email, password string) (Tokens, error) {
	var u User
	err := s.users.FindOne(ctx, bson.M{"email": normalize(email)}).Decode(&u)
	if errors.Is(err, mongo.ErrNoDocuments) {
		_ = bcrypt.CompareHashAndPassword(s.dummyHash, []byte(password))
		return Tokens{}, ErrCredentials
	}
	if err != nil {
		return Tokens{}, err
	}
	if bcrypt.CompareHashAndPassword(u.PasswordHash, []byte(password)) != nil {
		return Tokens{}, ErrCredentials
	}
	return s.issue(ctx, u, uuid.NewString())
}

func (s *Service) issue(ctx context.Context, u User, family string) (Tokens, error) {
	access, err := s.signer.Sign(auth.Principal{ID: u.ID, Email: u.Email, Role: u.Role}, s.accessTTL)
	if err != nil {
		return Tokens{}, err
	}
	refresh := rand.Text() + rand.Text()
	_, err = s.sessions.InsertOne(ctx, session{ID: hash(refresh), Family: family, UserID: u.ID, ExpiresAt: time.Now().Add(refreshTTL)})
	return Tokens{AccessToken: access, TokenType: "Bearer", ExpiresIn: int(s.accessTTL.Seconds()), RefreshToken: refresh}, err
}

func hash(token string) string {
	h := sha256.Sum256([]byte(token))
	return hex.EncodeToString(h[:])
}

// Refresh exchanges a refresh token for new tokens. Each works once: a second
// use means it was copied, so the whole family is signed out.
func (s *Service) Refresh(ctx context.Context, token string) (Tokens, error) {
	var old session
	err := s.sessions.FindOneAndUpdate(ctx, bson.M{"_id": hash(token)}, bson.M{"$min": bson.M{"usedAt": time.Now()}}).Decode(&old) // returns the state before
	if errors.Is(err, mongo.ErrNoDocuments) {
		return Tokens{}, ErrSession
	}
	if err != nil {
		return Tokens{}, err
	}
	if old.UsedAt != nil {
		if _, err := s.sessions.DeleteMany(ctx, bson.M{"family": old.Family}); err != nil {
			return Tokens{}, err
		}
		return Tokens{}, ErrSession
	}
	if time.Now().After(old.ExpiresAt) {
		return Tokens{}, ErrSession
	}
	var u User
	if err := s.users.FindOne(ctx, bson.M{"_id": old.UserID}).Decode(&u); err != nil {
		return Tokens{}, err
	}
	return s.issue(ctx, u, old.Family)
}

// Logout ends the session a refresh token belongs to. Access tokens already
// issued stay valid until they expire.
func (s *Service) Logout(ctx context.Context, token string) error {
	var current session
	err := s.sessions.FindOne(ctx, bson.M{"_id": hash(token)}).Decode(&current)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return nil
	}
	if err == nil {
		_, err = s.sessions.DeleteMany(ctx, bson.M{"family": current.Family})
	}
	return err
}
