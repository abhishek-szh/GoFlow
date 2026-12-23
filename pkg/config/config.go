// Package config reads typed settings from environment variables. Problems are
// collected so that a misconfigured service reports all of them at once.
package config

import (
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Values of APP_ENV.
const (
	Development = "development"
	Production  = "production"
)

// Loader reads variables through lookup, normally os.LookupEnv.
type Loader struct {
	lookup func(string) (string, bool)
	env    string
	errs   []error
}

// NewLoader also reads APP_ENV, which decides whether development defaults apply.
func NewLoader(lookup func(string) (string, bool)) *Loader {
	l := &Loader{lookup: lookup}
	l.env = l.String("APP_ENV", Development)
	if l.env != Development && l.env != Production {
		l.Fail("APP_ENV", "must be %q or %q, got %q", Development, Production, l.env)
	}
	return l
}

// Fail records a problem with a variable.
func (l *Loader) Fail(key, format string, args ...any) {
	l.errs = append(l.errs, fmt.Errorf("%s: "+format, append([]any{key}, args...)...))
}

// String returns the variable, or def when it is unset or empty.
func (l *Loader) String(key, def string) string {
	if v, _ := l.lookup(key); v != "" {
		return v
	}
	return def
}

// Required records an error when the variable is unset or empty.
func (l *Loader) Required(key string) string {
	v := l.String(key, "")
	if v == "" {
		l.Fail(key, "is required")
	}
	return v
}

// RequiredInProduction falls back to devDefault in development only.
func (l *Loader) RequiredInProduction(key, devDefault string) string {
	if l.env == Development {
		return l.String(key, devDefault)
	}
	return l.Required(key)
}

// PositiveDuration parses values such as "10s".
func (l *Loader) PositiveDuration(key string, def time.Duration) time.Duration {
	v := l.String(key, "")
	if v == "" {
		return def
	}
	d, err := time.ParseDuration(v)
	if err != nil || d <= 0 {
		l.Fail(key, "must be a positive duration such as 10s, got %q", v)
	}
	return d
}

// PositiveInt parses a whole number above zero.
func (l *Loader) PositiveInt(key string, def int) int {
	v := l.String(key, "")
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		l.Fail(key, "must be a positive integer, got %q", v)
	}
	return n
}

// OneOf accepts only the listed values; the first is the default.
func (l *Loader) OneOf(key string, allowed ...string) string {
	v := l.String(key, allowed[0])
	if !slices.Contains(allowed, v) {
		l.Fail(key, "must be one of %s, got %q", strings.Join(allowed, ", "), v)
	}
	return v
}

// List splits a comma-separated variable and drops empty entries.
func (l *Loader) List(key, def string) []string {
	return strings.FieldsFunc(l.String(key, def), func(r rune) bool { return r == ',' || r == ' ' })
}

// Parse reads a required variable through parse. The value is never repeated in
// the error, so it is safe for secrets.
func Parse[T any](l *Loader, key string, parse func(string) (T, error)) T {
	var zero T
	v := l.Required(key)
	if v == "" {
		return zero
	}
	parsed, err := parse(v)
	if err != nil {
		l.Fail(key, "%s", err)
	}
	return parsed
}

// Err returns every problem found so far, or nil.
func (l *Loader) Err() error {
	if len(l.errs) == 0 {
		return nil
	}
	return fmt.Errorf("invalid configuration:\n%w", errors.Join(l.errs...))
}

// Base holds the settings every service has.
type Base struct {
	Env             string
	LogLevel        slog.Level
	HTTPAddr        string
	ShutdownTimeout time.Duration
}

// Base loads the shared settings. Each service has its own development address
// so that all five can run side by side.
func (l *Loader) Base(devHTTPAddr string) Base {
	b := Base{
		Env:             l.env,
		HTTPAddr:        l.RequiredInProduction("HTTP_ADDR", devHTTPAddr),
		ShutdownTimeout: l.PositiveDuration("SHUTDOWN_TIMEOUT", 15*time.Second),
	}
	level := l.String("LOG_LEVEL", "info")
	if err := b.LogLevel.UnmarshalText([]byte(level)); err != nil {
		l.Fail("LOG_LEVEL", "must be debug, info, warn or error, got %q", level)
	}
	return b
}
