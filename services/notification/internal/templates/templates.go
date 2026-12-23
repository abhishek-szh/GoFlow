// Package templates renders the text of notifications.
package templates

import (
	"embed"
	"fmt"
	"strings"
	"text/template"
)

//go:embed *.tmpl
var files embed.FS

var parsed = template.Must(template.New("").Option("missingkey=error").Funcs(template.FuncMap{"money": money}).ParseFS(files, "*.tmpl"))

// Data is what templates can use.
type Data struct {
	OrderID  string
	Amount   int64
	Currency string
	Reason   string
}

// money assumes two decimals, which is right for the currencies GoFlow sells in.
// shortcut: wrong for JPY and similar, use a currency table when one is needed.
func money(amount int64, currency string) string {
	return fmt.Sprintf("%d.%02d %s", amount/100, amount%100, currency)
}

// Render returns the first line of the template as subject and the rest as body.
func Render(id string, d Data) (subject, body string, err error) {
	var b strings.Builder
	if err := parsed.ExecuteTemplate(&b, id+".tmpl", d); err != nil {
		return "", "", fmt.Errorf("render %s: %w", id, err)
	}
	subject, body, _ = strings.Cut(b.String(), "\n")
	return subject, strings.TrimSpace(body), nil
}
