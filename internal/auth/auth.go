// Package auth authenticates incoming webhook requests before any parsing.
package auth

import (
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
)

// ErrUnauthorized is returned (or wrapped) by every failed authentication.
// Messages never contain secrets or the caller-provided credential.
var ErrUnauthorized = errors.New("unauthorized")

// Authenticator verifies a request from its headers and raw body.
type Authenticator interface {
	Authenticate(h http.Header, body []byte) error
}

const sigPrefix = "sha256="

type hmacAuth struct{ secrets [][]byte }

// NewHMAC accepts X-Signature: sha256=<hex> where the digest is the
// HMAC-SHA256 of the raw body under any one of secrets (rotation).
func NewHMAC(secrets []string) Authenticator {
	a := hmacAuth{}
	for _, s := range secrets {
		a.secrets = append(a.secrets, []byte(s))
	}
	return a
}

func (a hmacAuth) Authenticate(h http.Header, body []byte) error {
	v := strings.TrimSpace(h.Get("X-Signature"))
	if len(v) < len(sigPrefix) || !strings.EqualFold(v[:len(sigPrefix)], sigPrefix) {
		return fmt.Errorf("%w: missing or malformed signature", ErrUnauthorized)
	}
	got, err := hex.DecodeString(v[len(sigPrefix):])
	if err != nil {
		return fmt.Errorf("%w: missing or malformed signature", ErrUnauthorized)
	}
	ok := false
	for _, s := range a.secrets { // no early exit: time does not reveal which secret matched
		m := hmac.New(sha256.New, s)
		m.Write(body)
		// hmac.Equal is a constant-time compare, so response timing leaks
		// nothing about how many leading bytes of the signature were right.
		if hmac.Equal(m.Sum(nil), got) {
			ok = true
		}
	}
	if !ok {
		return fmt.Errorf("%w: signature mismatch", ErrUnauthorized)
	}
	return nil
}

type bearerAuth struct{ tokens [][]byte }

// NewBearer accepts Authorization: Bearer <token> for any one of tokens.
// The scheme is case-insensitive.
func NewBearer(tokens []string) Authenticator {
	a := bearerAuth{}
	for _, t := range tokens {
		a.tokens = append(a.tokens, []byte(t))
	}
	return a
}

func (a bearerAuth) Authenticate(h http.Header, _ []byte) error {
	const scheme = "bearer "
	v := strings.TrimSpace(h.Get("Authorization"))
	if len(v) < len(scheme) || !strings.EqualFold(v[:len(scheme)], scheme) {
		return fmt.Errorf("%w: missing or malformed bearer token", ErrUnauthorized)
	}
	got := []byte(strings.TrimSpace(v[len(scheme):]))
	match := 0
	for _, t := range a.tokens { // constant-time compare, no early exit
		match |= subtle.ConstantTimeCompare(t, got)
	}
	if match != 1 {
		return fmt.Errorf("%w: invalid bearer token", ErrUnauthorized)
	}
	return nil
}

type chain []Authenticator

// Chain requires every authenticator to pass; the first failure is returned.
func Chain(as ...Authenticator) Authenticator { return chain(as) }

func (c chain) Authenticate(h http.Header, body []byte) error {
	for _, a := range c {
		if err := a.Authenticate(h, body); err != nil {
			return err
		}
	}
	return nil
}

type none struct{}

// None accepts every request. Whether it is allowed is decided by config.
func None() Authenticator { return none{} }

func (none) Authenticate(http.Header, []byte) error { return nil }

// FromConfig builds the authenticator for a WEBHOOK_AUTH_MODE value. Modes
// that need secrets or tokens fail closed when the list is empty, and any
// empty item is rejected (config drops blanks; this is defence in depth).
func FromConfig(mode string, secrets, tokens []string) (Authenticator, error) {
	needSecrets := mode == "hmac" || mode == "hmac+token"
	needTokens := mode == "token" || mode == "hmac+token"
	if needSecrets && len(secrets) == 0 {
		return nil, fmt.Errorf("auth mode %q requires at least one secret", mode)
	}
	if needTokens && len(tokens) == 0 {
		return nil, fmt.Errorf("auth mode %q requires at least one token", mode)
	}
	if slices.Contains(secrets, "") {
		return nil, errors.New("auth secrets must not be empty")
	}
	if slices.Contains(tokens, "") {
		return nil, errors.New("auth tokens must not be empty")
	}
	switch mode {
	case "hmac":
		return NewHMAC(secrets), nil
	case "token":
		return NewBearer(tokens), nil
	case "hmac+token":
		return Chain(NewHMAC(secrets), NewBearer(tokens)), nil
	case "none":
		return None(), nil
	}
	return nil, fmt.Errorf("unknown auth mode %q", mode)
}
