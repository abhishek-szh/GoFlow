package templates

import (
	"strings"
	"testing"

	"goflow/services/notification/internal/domain"
)

func TestEveryTemplateRenders(t *testing.T) {
	for event, id := range domain.TemplateFor {
		subject, body, err := Render(id, Data{OrderID: "o-1", Amount: 1905, Currency: "EUR", Reason: "no luck"})
		if err != nil || subject == "" || !strings.Contains(body, "o-1") || strings.Contains(body, "<no value>") {
			t.Errorf("%s: %q %q %v", event, subject, body, err)
		}
	}
	if _, body, _ := Render("payment_succeeded", Data{Amount: 1905, Currency: "EUR"}); !strings.Contains(body, "19.05 EUR") {
		t.Errorf("amount: %q", body)
	}
	if _, _, err := Render("missing", Data{}); err == nil {
		t.Error("rendered a template that does not exist")
	}
}

func TestValidEmail(t *testing.T) {
	for address, want := range map[string]bool{"a@b.co": true, "": false, "nope": false, "A <a@b.co>": false, "a@b.co\nBcc: x@y.z": false} {
		if domain.ValidEmail(address) != want {
			t.Errorf("%q: want %v", address, want)
		}
	}
}
