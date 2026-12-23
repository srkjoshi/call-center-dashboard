// Package config parses and validates process configuration from the environment.
package config

import (
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"
)

// Config is the validated runtime configuration.
type Config struct {
	Port        int
	Env         string
	DatabaseURL string

	AuthMode       string
	Secrets        []string
	Tokens         []string
	DashboardToken string

	BatchMax   int
	BatchWait  time.Duration
	QueueSize  int
	AckTimeout time.Duration

	Shards            int
	SLAAlertThreshold float64
	LogLevel          slog.Level
}

// vendorTimeout is the vendor's webhook deadline; the ack timeout must stay below it.
const vendorTimeout = 3 * time.Second

// IsProduction reports whether APP_ENV is "production".
func (c Config) IsProduction() bool { return c.Env == "production" }

// Load reads configuration through getenv and returns every validation error at once.
func Load(getenv func(string) string) (Config, error) {
	var errs []error
	fail := func(name, format string, args ...any) {
		errs = append(errs, fmt.Errorf("%s: %s", name, fmt.Sprintf(format, args...)))
	}
	str := func(name, def string) string {
		if v := strings.TrimSpace(getenv(name)); v != "" {
			return v
		}
		return def
	}
	integer := func(name string, def, lo, hi int) int {
		raw := str(name, strconv.Itoa(def))
		n, err := strconv.Atoi(raw)
		if err != nil || n < lo || n > hi {
			fail(name, "must be an integer in [%d, %d], got %q", lo, hi, raw)
			return def
		}
		return n
	}
	duration := func(name, def string, max time.Duration) time.Duration {
		raw := str(name, def)
		d, err := time.ParseDuration(raw)
		if err != nil || d <= 0 || (max > 0 && d >= max) {
			if max > 0 {
				fail(name, "must be a positive duration below %s, got %q", max, raw)
			} else {
				fail(name, "must be a positive duration, got %q", raw)
			}
			d, _ = time.ParseDuration(def)
		}
		return d
	}
	list := func(name string) []string {
		var out []string
		for _, p := range strings.Split(getenv(name), ",") {
			if p = strings.TrimSpace(p); p != "" {
				out = append(out, p)
			}
		}
		return out
	}

	c := Config{
		Port:           integer("PORT", 8080, 1, 65535),
		Env:            str("APP_ENV", "development"),
		DatabaseURL:    str("DATABASE_URL", ""),
		AuthMode:       str("WEBHOOK_AUTH_MODE", "hmac"),
		Secrets:        list("WEBHOOK_SECRETS"),
		Tokens:         list("WEBHOOK_TOKENS"),
		DashboardToken: str("DASHBOARD_TOKEN", ""),
		BatchMax:       integer("INGEST_BATCH_MAX", 500, 1, 1<<20),
		BatchWait:      duration("INGEST_BATCH_WAIT", "5ms", 0),
		QueueSize:      integer("INGEST_QUEUE_SIZE", 10000, 1, 1<<24),
		AckTimeout:     duration("INGEST_ACK_TIMEOUT", "2s", vendorTimeout),
		Shards:         integer("PROJECTOR_SHARDS", 8, 1, 1024),
	}

	if c.Env != "development" && c.Env != "production" {
		fail("APP_ENV", "must be development or production, got %q", c.Env)
	}
	if c.DatabaseURL == "" {
		fail("DATABASE_URL", "is required")
	}

	raw := str("SLA_ALERT_THRESHOLD", "80")
	// The negated range check also rejects NaN, for which every comparison is false.
	if v, err := strconv.ParseFloat(raw, 64); err != nil || !(v >= 0 && v <= 100) {
		fail("SLA_ALERT_THRESHOLD", "must be a number in [0, 100], got %q", raw)
	} else {
		c.SLAAlertThreshold = v
	}

	raw = str("LOG_LEVEL", "info")
	if err := c.LogLevel.UnmarshalText([]byte(raw)); err != nil {
		fail("LOG_LEVEL", "must be debug, info, warn or error, got %q", raw)
	}

	needSecrets, needTokens := false, false
	switch c.AuthMode {
	case "hmac":
		needSecrets = true
	case "token":
		needTokens = true
	case "hmac+token":
		needSecrets, needTokens = true, true
	case "none":
		if c.IsProduction() {
			fail("WEBHOOK_AUTH_MODE", "none is not allowed when APP_ENV=production")
		}
	default:
		fail("WEBHOOK_AUTH_MODE", "must be hmac, token, hmac+token or none, got %q", c.AuthMode)
	}
	if needSecrets && len(c.Secrets) == 0 {
		fail("WEBHOOK_SECRETS", "is required when WEBHOOK_AUTH_MODE=%s", c.AuthMode)
	}
	if needTokens && len(c.Tokens) == 0 {
		fail("WEBHOOK_TOKENS", "is required when WEBHOOK_AUTH_MODE=%s", c.AuthMode)
	}

	if err := errors.Join(errs...); err != nil {
		return Config{}, err
	}
	return c, nil
}
