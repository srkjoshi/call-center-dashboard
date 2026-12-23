package auth

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"strings"
	"testing"
)

func sign(secret string, body []byte) string {
	m := hmac.New(sha256.New, []byte(secret))
	m.Write(body)
	return "sha256=" + hex.EncodeToString(m.Sum(nil))
}

func hdr(k, v string) http.Header {
	h := http.Header{}
	if v != "" {
		h.Set(k, v)
	}
	return h
}

func TestHMAC(t *testing.T) {
	body := []byte(`{"a":1}`)
	a := NewHMAC([]string{"s1", "s2"})
	valid := sign("s1", body)
	tests := []struct {
		name string
		h    http.Header
		body []byte
		ok   bool
	}{
		{"valid", hdr("X-Signature", valid), body, true},
		{"uppercase hex", hdr("X-Signature", "sha256="+strings.ToUpper(strings.TrimPrefix(valid, "sha256="))), body, true},
		{"surrounding whitespace", hdr("X-Signature", "  "+valid+" "), body, true},
		{"rotated secret", hdr("X-Signature", sign("s2", body)), body, true},
		{"wrong secret", hdr("X-Signature", sign("nope", body)), body, false},
		{"missing header", http.Header{}, body, false},
		{"no prefix", hdr("X-Signature", strings.TrimPrefix(valid, "sha256=")), body, false},
		{"non-hex", hdr("X-Signature", "sha256=zzzz"), body, false},
		{"different body", hdr("X-Signature", valid), []byte(`{"a":2}`), false},
		{"empty header value", hdr("X-Signature", " "), body, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := a.Authenticate(tc.h, tc.body)
			if tc.ok && err != nil {
				t.Fatalf("want nil, got %v", err)
			}
			if !tc.ok && !errors.Is(err, ErrUnauthorized) {
				t.Fatalf("want ErrUnauthorized, got %v", err)
			}
			if err != nil && strings.Contains(err.Error(), "s1") {
				t.Fatalf("error leaks secret: %v", err)
			}
		})
	}
	if err := NewHMAC(nil).Authenticate(hdr("X-Signature", valid), body); !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("empty secret list must reject, got %v", err)
	}
}

func TestBearer(t *testing.T) {
	a := NewBearer([]string{"t1", "t2"})
	tests := []struct {
		name string
		v    string
		ok   bool
	}{
		{"valid", "Bearer t1", true},
		{"lowercase scheme", "bearer t1", true},
		{"second token", "Bearer t2", true},
		{"wrong token", "Bearer nope", false},
		{"missing", "", false},
		{"basic", "Basic t1", false},
		{"scheme only", "Bearer", false},
		{"prefix token", "Bearer t", false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := a.Authenticate(hdr("Authorization", tc.v), nil)
			if tc.ok && err != nil {
				t.Fatalf("want nil, got %v", err)
			}
			if !tc.ok && !errors.Is(err, ErrUnauthorized) {
				t.Fatalf("want ErrUnauthorized, got %v", err)
			}
		})
	}
}

type fixed struct{ err error }

func (f fixed) Authenticate(http.Header, []byte) error { return f.err }

func TestChain(t *testing.T) {
	e1, e2 := errors.New("first"), errors.New("second")
	if err := Chain(fixed{}, fixed{}).Authenticate(nil, nil); err != nil {
		t.Fatalf("both pass: %v", err)
	}
	if err := Chain(fixed{}, fixed{e2}).Authenticate(nil, nil); err != e2 {
		t.Fatalf("got %v", err)
	}
	if err := Chain(fixed{e1}, fixed{e2}).Authenticate(nil, nil); err != e1 {
		t.Fatalf("want first failing error, got %v", err)
	}
	if err := Chain().Authenticate(nil, nil); err != nil {
		t.Fatalf("empty chain: %v", err)
	}
}

func TestNone(t *testing.T) {
	if err := None().Authenticate(nil, nil); err != nil {
		t.Fatal(err)
	}
}

func TestFromConfig(t *testing.T) {
	body := []byte("x")
	good := http.Header{}
	good.Set("X-Signature", sign("s", body))
	good.Set("Authorization", "Bearer t")
	sigOnly := hdr("X-Signature", sign("s", body))
	tokOnly := hdr("Authorization", "Bearer t")
	S, T := []string{"s"}, []string{"t"}

	tests := []struct {
		mode      string
		pass, bad http.Header
	}{
		{"hmac", sigOnly, tokOnly},
		{"token", tokOnly, sigOnly},
		{"hmac+token", good, sigOnly},
		{"none", http.Header{}, nil},
	}
	for _, tc := range tests {
		t.Run(tc.mode, func(t *testing.T) {
			a, err := FromConfig(tc.mode, S, T)
			if err != nil {
				t.Fatal(err)
			}
			if err := a.Authenticate(tc.pass, body); err != nil {
				t.Fatalf("pass case: %v", err)
			}
			if tc.bad != nil {
				if err := a.Authenticate(tc.bad, body); !errors.Is(err, ErrUnauthorized) {
					t.Fatalf("bad case: %v", err)
				}
			}
		})
	}

	for _, c := range []struct {
		mode string
		s, t []string
	}{
		{"bogus", S, T}, {"", S, T},
		{"hmac", nil, T}, {"token", S, nil},
		{"hmac+token", nil, T}, {"hmac+token", S, nil},
		{"hmac", []string{""}, nil}, {"token", nil, []string{"a", ""}},
		{"hmac+token", []string{"s", ""}, T}, {"hmac+token", S, []string{""}},
	} {
		if a, err := FromConfig(c.mode, c.s, c.t); err == nil || a != nil {
			t.Fatalf("%q %v %v: want error, got %v", c.mode, c.s, c.t, err)
		}
	}
	if _, err := FromConfig("none", nil, nil); err != nil {
		t.Fatalf("none needs no secrets: %v", err)
	}
}
