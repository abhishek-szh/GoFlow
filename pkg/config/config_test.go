package config

import (
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"
)

func loader(env map[string]string) *Loader {
	return NewLoader(func(k string) (string, bool) { v, ok := env[k]; return v, ok })
}

func TestBaseDevelopmentDefaults(t *testing.T) {
	l := loader(nil)
	got := l.Base("127.0.0.1:8081")
	want := Base{Env: Development, LogLevel: slog.LevelInfo, HTTPAddr: "127.0.0.1:8081", ShutdownTimeout: 15 * time.Second}
	if err := l.Err(); err != nil || got != want {
		t.Fatalf("got %+v, %v; want %+v", got, err, want)
	}
}

func TestBaseOverrides(t *testing.T) {
	l := loader(map[string]string{"APP_ENV": "production", "HTTP_ADDR": ":80", "LOG_LEVEL": "debug", "SHUTDOWN_TIMEOUT": "3s"})
	got := l.Base("127.0.0.1:8081")
	want := Base{Env: Production, LogLevel: slog.LevelDebug, HTTPAddr: ":80", ShutdownTimeout: 3 * time.Second}
	if err := l.Err(); err != nil || got != want {
		t.Fatalf("got %+v, %v; want %+v", got, err, want)
	}
}

func TestErrors(t *testing.T) {
	tests := map[string]struct {
		env  map[string]string
		want []string
	}{
		"production has no dev defaults": {map[string]string{"APP_ENV": "production", "X": "set"}, []string{"HTTP_ADDR: is required"}},
		"empty counts as missing":        {map[string]string{"X": ""}, []string{"X: is required"}},
		"unknown environment":            {map[string]string{"APP_ENV": "prod", "HTTP_ADDR": ":80", "X": "set"}, []string{"APP_ENV: must be"}},
		"zero duration":                  {map[string]string{"SHUTDOWN_TIMEOUT": "0s", "X": "set"}, []string{"SHUTDOWN_TIMEOUT: must be"}},
		"all problems at once":           {map[string]string{"LOG_LEVEL": "loud", "SHUTDOWN_TIMEOUT": "soon"}, []string{"LOG_LEVEL: must be", "SHUTDOWN_TIMEOUT: must be", "X: is required"}},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			l := loader(tt.env)
			l.Base("127.0.0.1:8081")
			l.Required("X")
			err := l.Err()
			if err == nil {
				t.Fatal("expected an error")
			}
			if got := strings.Count(err.Error(), "\n"); got != len(tt.want) {
				t.Errorf("got %d problems, want %d: %v", got, len(tt.want), err)
			}
			for _, w := range tt.want {
				if !strings.Contains(err.Error(), w) {
					t.Errorf("missing %q in: %v", w, err)
				}
			}
		})
	}
}

func TestTypedValues(t *testing.T) {
	l := loader(map[string]string{"N": "7", "MODE": "b", "LIST": "x, y,"})
	n, d, mode, list := l.PositiveInt("N", 1), l.PositiveInt("UNSET", 3), l.OneOf("MODE", "a", "b"), l.List("LIST", "")
	if err := l.Err(); err != nil || n != 7 || d != 3 || mode != "b" || strings.Join(list, "|") != "x|y" {
		t.Errorf("got %d %d %s %v, %v", n, d, mode, list, err)
	}

	l = loader(map[string]string{"N": "-1", "MODE": "c", "KEY": "hunter2"})
	l.PositiveInt("N", 1)
	l.OneOf("MODE", "a", "b")
	Parse(l, "KEY", func(string) (int, error) { return 0, errors.New("must be a key") })
	Parse(l, "MISSING", func(string) (int, error) { return 0, nil })
	err := l.Err()
	if err == nil || strings.Contains(err.Error(), "hunter2") {
		t.Fatalf("bad error: %v", err)
	}
	for _, want := range []string{"N: must", "MODE: must", "KEY: must be a key", "MISSING: is required"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("missing %q in %v", want, err)
		}
	}
}
