package domain

import (
	"errors"
	"strings"
	"testing"
)

func TestProductValidate(t *testing.T) {
	good := Product{Name: "n", SKU: "s", Price: 1, Currency: "EUR"}
	if err := good.Validate(); err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]func(*Product){
		"name": func(p *Product) { p.Name = "" }, "long name": func(p *Product) { p.Name = strings.Repeat("x", 201) },
		"sku": func(p *Product) { p.SKU = "" }, "free": func(p *Product) { p.Price = 0 }, "negative": func(p *Product) { p.Price = -1 },
		"expensive": func(p *Product) { p.Price = maxPrice + 1 }, "currency": func(p *Product) { p.Currency = "eur" },
	} {
		p := good
		change(&p)
		if err := p.Validate(); !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestValidateReservation(t *testing.T) {
	for name, tt := range map[string]struct {
		order string
		items []Item
		ok    bool
	}{
		"good": {"o", []Item{{"a", 1}, {"b", 2}}, true}, "no order": {"", []Item{{"a", 1}}, false}, "no items": {"o", nil, false},
		"zero": {"o", []Item{{"a", 0}}, false}, "negative": {"o", []Item{{"a", -5}}, false}, "twice": {"o", []Item{{"a", 1}, {"a", 1}}, false},
	} {
		if err := ValidateReservation(tt.order, tt.items); (err == nil) != tt.ok {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestShortage(t *testing.T) {
	active := map[string]bool{"a": true, "b": true, "off": false}
	stock := map[string]Stock{"a": {Available: 2}, "b": {Available: 1}, "off": {Available: 9}}
	for name, tt := range map[string]struct {
		items []Item
		ok    bool
	}{
		"exactly enough": {[]Item{{"a", 2}, {"b", 1}}, true}, "one short": {[]Item{{"a", 2}, {"b", 2}}, false},
		"inactive": {[]Item{{"off", 1}}, false}, "unknown": {[]Item{{"x", 1}}, false},
	} {
		if got := Shortage(tt.items, active, stock); (got == "") != tt.ok {
			t.Errorf("%s: %q", name, got)
		}
	}
}

func TestSameItems(t *testing.T) {
	a := []Item{{"a", 1}, {"b", 2}}
	if !SameItems(a, []Item{{"b", 2}, {"a", 1}}) || SameItems(a, a[:1]) || SameItems(a, []Item{{"a", 1}, {"b", 3}}) {
		t.Error("wrong comparison")
	}
}
