package main

import (
	"strings"
	"testing"
)

func TestComplete(t *testing.T) {
	example := []byte("# note\nA=generate\nB=plain\n# C=ignored\nK=generate-key\nP=public-key-of K\n")
	first, err := complete(example, nil)
	if err != nil {
		t.Fatal(err)
	}
	if n := strings.Count(string(first), "\n"); n != 4 || strings.Contains(string(first), "generate") || !strings.Contains(string(first), "B=plain\n") {
		t.Errorf("got %q", first)
	}
	if again, err := complete(example, first); err != nil || len(again) != 0 {
		t.Errorf("a second run added %q, %v", again, err)
	}
	if added, _ := complete(example, []byte("A=mine\nK="+strings.Repeat("A", 43)+"=\n")); strings.HasPrefix(string(added), "A=") || !strings.Contains(string(added), "P=") {
		t.Errorf("added %q", added)
	}
	if _, err := complete(example, []byte("K=broken\n")); err == nil {
		t.Error("derived a public key from nonsense")
	}
}
