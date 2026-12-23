// Command initenv creates .env from .env.example, or adds what an existing .env
// lacks. It never changes a value that is already there.
package main

import (
	"bufio"
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strings"
)

func main() {
	if err := run(".env.example", ".env"); err != nil {
		fmt.Fprintln(os.Stderr, "initenv:", err)
		os.Exit(1)
	}
}

//nolint:gosec // main passes constant paths
func run(examplePath, envPath string) error {
	example, err := os.ReadFile(examplePath)
	if err != nil {
		return err
	}
	current, err := os.ReadFile(envPath)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	added, err := complete(example, current)
	if err != nil || len(added) == 0 {
		return err
	}
	if len(current) > 0 && !bytes.HasSuffix(current, []byte("\n")) {
		added = append([]byte("\n"), added...)
	}
	f, err := os.OpenFile(envPath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(added); err != nil {
		return errors.Join(err, f.Close())
	}
	fmt.Println("updated", envPath)
	return f.Close()
}

// complete returns the lines of example whose variables current does not set.
// The value "generate" becomes a random password, "generate-key" an Ed25519
// seed, and "public-key-of NAME" the public key of the seed in NAME.
func complete(example, current []byte) ([]byte, error) {
	values := map[string]string{}
	for _, line := range strings.Split(string(current), "\n") {
		if k, v, ok := strings.Cut(line, "="); ok {
			values[k] = v
		}
	}
	var out bytes.Buffer
	for scanner := bufio.NewScanner(bytes.NewReader(example)); scanner.Scan(); {
		k, v, ok := strings.Cut(scanner.Text(), "=")
		if _, exists := values[k]; !ok || strings.HasPrefix(k, "#") || exists {
			continue
		}
		switch {
		case v == "generate":
			v = rand.Text()
		case v == "generate-key":
			seed := make([]byte, ed25519.SeedSize)
			_, _ = rand.Read(seed) // never fails
			v = base64.StdEncoding.EncodeToString(seed)
		case strings.HasPrefix(v, "public-key-of "):
			seed, err := base64.StdEncoding.DecodeString(values[strings.TrimPrefix(v, "public-key-of ")])
			if err != nil || len(seed) != ed25519.SeedSize {
				return nil, fmt.Errorf("%s: no valid private key to derive it from", k)
			}
			v = base64.StdEncoding.EncodeToString(ed25519.NewKeyFromSeed(seed).Public().(ed25519.PublicKey))
		}
		values[k] = v
		fmt.Fprintf(&out, "%s=%s\n", k, v)
	}
	return out.Bytes(), nil
}
