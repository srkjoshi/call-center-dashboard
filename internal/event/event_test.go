package event

import (
	"encoding/json"
	"errors"
	"testing"
	"time"
)

// body marshals a valid call.answered and applies overrides; a nil value deletes the key.
func body(over map[string]any) []byte {
	m := map[string]any{
		"event_id":    "e1",
		"run_id":      "r1",
		"type":        "call.answered",
		"occurred_at": "2026-01-15T23:52:07.000Z",
		"call_id":     "c1",
		"agent_id":    "a1",
		"data":        map[string]any{},
	}
	for k, v := range over {
		if v == deleteKey {
			delete(m, k)
		} else {
			m[k] = v
		}
	}
	b, err := json.Marshal(m)
	if err != nil {
		panic(err)
	}
	return b
}

const deleteKey = "\x00delete"

func d(kv ...any) map[string]any {
	m := map[string]any{}
	for i := 0; i < len(kv); i += 2 {
		m[kv[i].(string)] = kv[i+1]
	}
	return m
}

func TestDecode_Valid(t *testing.T) {
	cases := []struct {
		name string
		over map[string]any
		want Event
	}{
		{"queued", d("type", "call.queued", "agent_id", deleteKey, "data", d("from", "+1", "queue", "sales")),
			Event{Type: CallQueued, CallID: "c1", Data: Data{From: "+1", Queue: "sales"}}},
		{"ringing", d("type", "call.ringing"),
			Event{Type: CallRinging, CallID: "c1", AgentID: "a1"}},
		{"answered", d(),
			Event{Type: CallAnswered, CallID: "c1", AgentID: "a1"}},
		{"ended", d("type", "call.ended", "agent_id", deleteKey, "data", d("reason", "abandoned")),
			Event{Type: CallEnded, CallID: "c1", Data: Data{Reason: "abandoned"}}},
		{"status", d("type", "agent.status_changed", "call_id", deleteKey, "data", d("status", "break", "name", "Ann")),
			Event{Type: AgentStatusChanged, AgentID: "a1", Data: Data{Status: "break", Name: "Ann"}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			in := body(tc.over)
			ev, err := Decode(in)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if ev.EventID != "e1" || ev.RunID != "r1" {
				t.Errorf("envelope: %+v", ev)
			}
			if ev.Type != tc.want.Type || ev.CallID != tc.want.CallID || ev.AgentID != tc.want.AgentID || ev.Data != tc.want.Data {
				t.Errorf("got %+v want %+v", ev, tc.want)
			}
			if ev.OccurredAt.Location() != time.UTC {
				t.Errorf("location = %v", ev.OccurredAt.Location())
			}
			if string(ev.Raw) != string(in) {
				t.Errorf("raw mismatch")
			}
			if !ev.ReceivedAt.IsZero() {
				t.Errorf("ReceivedAt should be zero")
			}
		})
	}
}

func TestDecode(t *testing.T) {
	ended := func(data any) map[string]any {
		return d("type", "call.ended", "data", data)
	}
	status := func(data any) map[string]any {
		return d("type", "agent.status_changed", "data", data)
	}
	cases := []struct {
		name  string
		in    []byte
		code  string
		field string
	}{
		{"json open brace", []byte(`{`), "invalid_json", ""},
		{"json array", []byte(`[]`), "invalid_json", ""},
		{"json null", []byte(`null`), "invalid_json", ""},
		{"json string", []byte(`"x"`), "invalid_json", ""},
		{"json trailing", []byte(`{"a":1} trailing`), "invalid_json", ""},
		{"json second object", []byte(`{"a":1}{"b":2}`), "invalid_json", ""},

		{"event_id absent", body(d("event_id", deleteKey)), "missing_field", "event_id"},
		{"event_id empty", body(d("event_id", "")), "missing_field", "event_id"},
		{"event_id null", body(d("event_id", nil)), "missing_field", "event_id"},
		{"run_id absent", body(d("run_id", deleteKey)), "missing_field", "run_id"},
		{"run_id empty", body(d("run_id", "")), "missing_field", "run_id"},
		{"type absent", body(d("type", deleteKey)), "missing_field", "type"},
		{"type empty", body(d("type", "")), "missing_field", "type"},
		{"occurred_at absent", body(d("occurred_at", deleteKey)), "missing_field", "occurred_at"},
		{"occurred_at empty", body(d("occurred_at", "")), "missing_field", "occurred_at"},

		{"queued call_id absent", body(d("type", "call.queued", "call_id", deleteKey)), "missing_field", "call_id"},
		{"ringing call_id absent", body(d("type", "call.ringing", "call_id", deleteKey)), "missing_field", "call_id"},
		{"answered call_id absent", body(d("call_id", deleteKey)), "missing_field", "call_id"},
		{"ringing agent_id absent", body(d("type", "call.ringing", "agent_id", deleteKey)), "missing_field", "agent_id"},
		{"answered agent_id absent", body(d("agent_id", deleteKey)), "missing_field", "agent_id"},
		{"ended reason absent", body(ended(d())), "missing_field", "data.reason"},
		{"ended data absent", body(d("type", "call.ended", "data", deleteKey)), "missing_field", "data.reason"},
		{"status status absent", body(status(d())), "missing_field", "data.status"},

		{"event_id number", body(d("event_id", 5)), "invalid_field", "event_id"},
		{"occurred_at bad", body(d("occurred_at", "yesterday")), "invalid_field", "occurred_at"},
		{"occurred_at number", body(d("occurred_at", 1736985127)), "invalid_field", "occurred_at"},
		{"data string", body(d("data", "x")), "invalid_field", "data"},
		{"data array", body(d("data", []any{})), "invalid_field", "data"},
		{"call_id number", body(d("call_id", 5)), "invalid_field", "call_id"},
		{"agent_id object", body(d("agent_id", d())), "invalid_field", "agent_id"},
		{"data.name number", body(d("data", d("name", 5))), "invalid_field", "data.name"},
		{"reason dropped", body(ended(d("reason", "dropped"))), "invalid_field", "data.reason"},
		{"status busy", body(status(d("status", "busy"))), "invalid_field", "data.status"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Decode(tc.in)
			var ve *ValidationError
			if !errors.As(err, &ve) {
				t.Fatalf("err = %v, want *ValidationError", err)
			}
			if ve.Code != tc.code || ve.Field != tc.field {
				t.Errorf("got %s/%s want %s/%s", ve.Code, ve.Field, tc.code, tc.field)
			}
			if ve.Message == "" {
				t.Errorf("empty message")
			}
		})
	}
}

func TestDecode_PerTypeMissing(t *testing.T) {
	cases := []struct {
		name  string
		over  map[string]any
		field string
	}{
		{"ended call_id", d("type", "call.ended", "call_id", deleteKey, "data", d("reason", "completed")), "call_id"},
		{"status agent_id", d("type", "agent.status_changed", "agent_id", deleteKey, "data", d("status", "break")), "agent_id"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Decode(body(tc.over))
			var ve *ValidationError
			if !errors.As(err, &ve) || ve.Code != "missing_field" || ve.Field != tc.field {
				t.Fatalf("err = %v", err)
			}
		})
	}
}

func TestDecode_UnknownType(t *testing.T) {
	ev, err := Decode(body(d("type", "call.transferred")))
	if !errors.Is(err, ErrUnknownType) {
		t.Fatalf("err = %v", err)
	}
	if ev.EventID != "e1" || ev.RunID != "r1" || ev.Type != "call.transferred" || ev.OccurredAt.IsZero() {
		t.Errorf("envelope not filled: %+v", ev)
	}

	_, err = Decode(body(d("type", "call.transferred", "occurred_at", deleteKey)))
	var ve *ValidationError
	if !errors.As(err, &ve) || ve.Code != "missing_field" || ve.Field != "occurred_at" {
		t.Fatalf("err = %v", err)
	}
}

func TestDecode_OptionalFields(t *testing.T) {
	if _, err := Decode(body(d("type", "call.queued", "agent_id", deleteKey, "data", deleteKey))); err != nil {
		t.Errorf("queued without data: %v", err)
	}
	if _, err := Decode(body(d("type", "call.queued", "data", nil))); err != nil {
		t.Errorf("queued with null data: %v", err)
	}
	if _, err := Decode(body(d("type", "agent.status_changed", "data", d("status", "offline")))); err != nil {
		t.Errorf("status without name: %v", err)
	}
}

func TestDecode_TimestampOffsets(t *testing.T) {
	want := time.Date(2026, 1, 15, 23, 52, 7, 0, time.UTC)
	for _, s := range []string{"2026-01-15T23:52:07Z", "2026-01-16T05:22:07+05:30", "2026-01-15T23:52:07.000Z"} {
		ev, err := Decode(body(d("occurred_at", s)))
		if err != nil {
			t.Fatalf("%s: %v", s, err)
		}
		if !ev.OccurredAt.Equal(want) || ev.OccurredAt.Location() != time.UTC {
			t.Errorf("%s -> %v", s, ev.OccurredAt)
		}
	}
	ev, err := Decode(body(d("occurred_at", "2026-01-15T23:52:07.123456Z")))
	if err != nil {
		t.Fatal(err)
	}
	if ev.OccurredAt.Nanosecond() != 123456000 {
		t.Errorf("nanos = %d", ev.OccurredAt.Nanosecond())
	}
}

func TestValidationError_Error(t *testing.T) {
	for _, tc := range []struct {
		e    *ValidationError
		want string
	}{
		{&ValidationError{Code: "missing_field", Field: "run_id", Message: "required"}, "run_id: required"},
		{&ValidationError{Code: "invalid_json", Message: "body is not valid JSON"}, "body is not valid JSON"},
	} {
		if got := tc.e.Error(); got != tc.want {
			t.Errorf("got %q, want %q", got, tc.want)
		}
	}
}

func TestDecode_UnstorableCharacters(t *testing.T) {
	// name is spliced into the JSON source as-is, so escapes stay escapes.
	withName := func(name string) []byte {
		return []byte(`{"event_id":"e1","run_id":"r1","type":"agent.status_changed","occurred_at":"2026-01-15T23:52:07Z",` +
			`"agent_id":"a1","data":{"status":"available","name":"` + name + `"}}`)
	}
	cases := []struct {
		name, src string
		want      string // decoded name; "" means rejected as unstorable
	}{
		{"NUL escape", `Ann\u0000`, ""},
		{"lone high surrogate upper hex", `\uD800`, ""},
		{"lone high surrogate", `\ud800`, ""},
		{"high surrogate then non-low escape", `\uD83D\u0041`, ""},
		{"high surrogate then plain text", `\ud83dx`, ""},
		{"lone low surrogate", `\udc00`, ""},
		{"raw NUL byte", "Ann\x00", ""},
		{"invalid UTF-8", "Ann\xff", ""},
		{"valid surrogate pair", `\ud83d\ude00`, "\U0001F600"},
		{"raw emoji", "\U0001F600", "\U0001F600"},
		{"escaped backslash before u0000", `\\u0000`, `\u0000`},
		{"escaped backslash then NUL escape", `\\\u0000`, ""},
		{"valid surrogate pair upper hex", `\uD83D\uDE00`, "\U0001F600"},
		{"valid surrogate pair mixed case", `\uD83d\uDe00`, "\U0001F600"},
		{"other escapes", `A\"n\n`, "A\"n\n"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ev, err := Decode(withName(c.src))
			if c.want == "" {
				var verr *ValidationError
				if !errors.As(err, &verr) || verr.Code != CodeInvalidField || verr.Field != "body" {
					t.Fatalf("got %v, want invalid_field on body", err)
				}
				return
			}
			if err != nil || ev.Data.Name != c.want {
				t.Fatalf("got %q, %v; want %q", ev.Data.Name, err, c.want)
			}
		})
	}
}

func TestDecode_MalformedUnicodeEscapeIsInvalidJSON(t *testing.T) {
	for _, src := range []string{`{"a":"\uZZZZ"}`, `{"a":"\u12"}`, `{"a":"x\`} {
		var verr *ValidationError
		if _, err := Decode([]byte(src)); !errors.As(err, &verr) || verr.Code != CodeInvalidJSON {
			t.Errorf("%s: got %v, want invalid_json", src, err)
		}
	}
}
