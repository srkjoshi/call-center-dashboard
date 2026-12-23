package config

import (
	"log/slog"
	"reflect"
	"strings"
	"testing"
	"time"
)

func env(m map[string]string) func(string) string {
	return func(k string) string { return m[k] }
}

func TestLoad_Defaults(t *testing.T) {
	c, err := Load(env(map[string]string{"DATABASE_URL": "postgres://x", "WEBHOOK_SECRETS": "s1"}))
	if err != nil {
		t.Fatal(err)
	}
	if c.Port != 8080 || c.Env != "development" || c.AuthMode != "hmac" ||
		c.BatchMax != 500 || c.BatchWait != 5*time.Millisecond || c.QueueSize != 10000 ||
		c.AckTimeout != 2*time.Second || c.Shards != 8 || c.SLAAlertThreshold != 80 ||
		c.LogLevel != slog.LevelInfo || c.DatabaseURL != "postgres://x" ||
		!reflect.DeepEqual(c.Secrets, []string{"s1"}) {
		t.Fatalf("unexpected config: %+v", c)
	}
	if c.IsProduction() {
		t.Fatal("development must not be production")
	}
}

func TestLoad_Overrides(t *testing.T) {
	c, err := Load(env(map[string]string{
		"DATABASE_URL": "d", "WEBHOOK_AUTH_MODE": "token", "WEBHOOK_TOKENS": "t1",
		"APP_ENV": "production", "PORT": "9000", "INGEST_BATCH_MAX": "10",
		"INGEST_BATCH_WAIT": "1ms", "INGEST_QUEUE_SIZE": "5", "INGEST_ACK_TIMEOUT": "1s",
		"PROJECTOR_SHARDS": "2", "SLA_ALERT_THRESHOLD": "90.5", "LOG_LEVEL": "debug",
		"DASHBOARD_TOKEN": "dash",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if c.Port != 9000 || c.BatchMax != 10 || c.BatchWait != time.Millisecond || c.QueueSize != 5 ||
		c.AckTimeout != time.Second || c.Shards != 2 || c.SLAAlertThreshold != 90.5 ||
		c.LogLevel != slog.LevelDebug || c.DashboardToken != "dash" || !c.IsProduction() ||
		!reflect.DeepEqual(c.Tokens, []string{"t1"}) {
		t.Fatalf("unexpected config: %+v", c)
	}
}

func TestLoad_ListsTrimmed(t *testing.T) {
	c, err := Load(env(map[string]string{"DATABASE_URL": "d", "WEBHOOK_SECRETS": " a , b ,,"}))
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(c.Secrets, []string{"a", "b"}) {
		t.Fatalf("got %#v", c.Secrets)
	}
}

func TestLoad_Errors(t *testing.T) {
	base := func(kv ...string) map[string]string {
		m := map[string]string{"DATABASE_URL": "d", "WEBHOOK_SECRETS": "s"}
		for i := 0; i < len(kv); i += 2 {
			m[kv[i]] = kv[i+1]
		}
		return m
	}
	cases := []struct {
		name, want string
		env        map[string]string
	}{
		{"missing db", "DATABASE_URL", map[string]string{"WEBHOOK_SECRETS": "s"}},
		{"bad port", "PORT", base("PORT", "abc")},
		{"port range", "PORT", base("PORT", "70000")},
		{"batch max zero", "INGEST_BATCH_MAX", base("INGEST_BATCH_MAX", "0")},
		{"batch wait", "INGEST_BATCH_WAIT", base("INGEST_BATCH_WAIT", "xyz")},
		{"batch wait nonpositive", "INGEST_BATCH_WAIT", base("INGEST_BATCH_WAIT", "0s")},
		{"queue size", "INGEST_QUEUE_SIZE", base("INGEST_QUEUE_SIZE", "0")},
		{"ack bad", "INGEST_ACK_TIMEOUT", base("INGEST_ACK_TIMEOUT", "xyz")},
		{"ack too long", "INGEST_ACK_TIMEOUT", base("INGEST_ACK_TIMEOUT", "3s")},
		{"ack nonpositive", "INGEST_ACK_TIMEOUT", base("INGEST_ACK_TIMEOUT", "0s")},
		{"shards", "PROJECTOR_SHARDS", base("PROJECTOR_SHARDS", "0")},
		{"sla bad", "SLA_ALERT_THRESHOLD", base("SLA_ALERT_THRESHOLD", "abc")},
		{"sla range", "SLA_ALERT_THRESHOLD", base("SLA_ALERT_THRESHOLD", "101")},
		{"sla NaN", "SLA_ALERT_THRESHOLD", base("SLA_ALERT_THRESHOLD", "NaN")},
		{"sla Inf", "SLA_ALERT_THRESHOLD", base("SLA_ALERT_THRESHOLD", "Inf")},
		{"sla -Inf", "SLA_ALERT_THRESHOLD", base("SLA_ALERT_THRESHOLD", "-Inf")},
		{"log level", "LOG_LEVEL", base("LOG_LEVEL", "loud")},
		{"auth mode", "WEBHOOK_AUTH_MODE", base("WEBHOOK_AUTH_MODE", "magic")},
		{"hmac no secrets", "WEBHOOK_SECRETS", map[string]string{"DATABASE_URL": "d"}},
		{"hmac+token no tokens", "WEBHOOK_TOKENS", base("WEBHOOK_AUTH_MODE", "hmac+token")},
		{"hmac+token no secrets", "WEBHOOK_SECRETS", map[string]string{"DATABASE_URL": "d", "WEBHOOK_AUTH_MODE": "hmac+token", "WEBHOOK_TOKENS": "t"}},
		{"token no tokens", "WEBHOOK_TOKENS", base("WEBHOOK_AUTH_MODE", "token")},
		{"none in prod", "WEBHOOK_AUTH_MODE", base("WEBHOOK_AUTH_MODE", "none", "APP_ENV", "production")},
		{"bad env", "APP_ENV", base("APP_ENV", "staging")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Load(env(tc.env))
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("want error naming %s, got %v", tc.want, err)
			}
		})
	}
}

func TestLoad_NoneAllowedInDev(t *testing.T) {
	if _, err := Load(env(map[string]string{"DATABASE_URL": "d", "WEBHOOK_AUTH_MODE": "none"})); err != nil {
		t.Fatal(err)
	}
}

func TestLoad_ReportsAllErrors(t *testing.T) {
	_, err := Load(env(map[string]string{"PORT": "abc", "PROJECTOR_SHARDS": "0"}))
	if err == nil {
		t.Fatal("expected error")
	}
	for _, v := range []string{"DATABASE_URL", "PORT", "PROJECTOR_SHARDS"} {
		if !strings.Contains(err.Error(), v) {
			t.Errorf("error should name %s: %v", v, err)
		}
	}
}
