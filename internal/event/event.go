// Package event is the strict parser for vendor webhook bodies.
package event

import (
	"bytes"
	"encoding/json"
	"io"
	"time"
)

// Type is a webhook event type.
type Type string

const (
	CallQueued         Type = "call.queued"
	CallRinging        Type = "call.ringing"
	CallAnswered       Type = "call.answered"
	CallEnded          Type = "call.ended"
	AgentStatusChanged Type = "agent.status_changed"
)

// Data holds the optional per-type payload.
type Data struct {
	From, Queue, Reason, Status, Name string
}

// Event is a decoded webhook.
type Event struct {
	EventID, RunID  string
	Type            Type
	OccurredAt      time.Time // UTC
	CallID, AgentID string
	Data            Data
	Raw             []byte    // exact request body
	ReceivedAt      time.Time // zero after Decode; set by the Batcher at submit and by stores when reading back
}

type fields map[string]json.RawMessage

// str reads an optional string field. Absent and null yield "" with no error;
// a present value of another JSON type is invalid_field.
func (f fields) str(key, name string) (string, *ValidationError) {
	raw, ok := f[key]
	if !ok || string(raw) == "null" {
		return "", nil
	}
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		return "", invalid(name, "must be a string")
	}
	return s, nil
}

// required is str plus a non-empty check.
func (f fields) required(key string) (string, *ValidationError) {
	s, err := f.str(key, key)
	if err != nil {
		return "", err
	}
	if s == "" {
		return "", missing(key)
	}
	return s, nil
}

// Decode parses and validates a webhook body.
// It returns a *ValidationError, ErrUnknownType (with the envelope filled), or nil.
func Decode(body []byte) (Event, error) {
	if !storable(body) {
		return Event{}, invalid("body", "contains characters that cannot be stored (NUL, unpaired surrogate or invalid UTF-8)")
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	var top fields
	if err := dec.Decode(&top); err != nil || top == nil {
		return Event{}, &ValidationError{Code: CodeInvalidJSON, Message: "body is not a JSON object"}
	}
	if _, err := dec.Token(); err != io.EOF {
		return Event{}, &ValidationError{Code: CodeInvalidJSON, Message: "unexpected data after JSON object"}
	}

	ev := Event{Raw: body}
	var verr *ValidationError
	if ev.EventID, verr = top.required("event_id"); verr != nil {
		return Event{}, verr
	}
	if ev.RunID, verr = top.required("run_id"); verr != nil {
		return Event{}, verr
	}
	typ, verr := top.required("type")
	if verr != nil {
		return Event{}, verr
	}
	ev.Type = Type(typ)
	ts, verr := top.required("occurred_at")
	if verr != nil {
		return Event{}, verr
	}
	t, err := time.Parse(time.RFC3339Nano, ts)
	if err != nil {
		return Event{}, invalid("occurred_at", "not an RFC 3339 timestamp")
	}
	ev.OccurredAt = t.UTC()

	validate, known := validators[ev.Type]
	if !known {
		return ev, ErrUnknownType
	}

	if ev.CallID, verr = top.str("call_id", "call_id"); verr != nil {
		return Event{}, verr
	}
	if ev.AgentID, verr = top.str("agent_id", "agent_id"); verr != nil {
		return Event{}, verr
	}
	if verr = decodeData(top, &ev.Data); verr != nil {
		return Event{}, verr
	}
	if verr = validate(&ev); verr != nil {
		return Event{}, verr
	}
	return ev, nil
}

func decodeData(top fields, d *Data) *ValidationError {
	raw, ok := top["data"]
	if !ok || string(raw) == "null" {
		return nil
	}
	var df fields
	if err := json.Unmarshal(raw, &df); err != nil {
		return invalid("data", "must be an object")
	}
	for _, f := range []struct {
		key string
		dst *string
	}{{"from", &d.From}, {"queue", &d.Queue}, {"reason", &d.Reason}, {"status", &d.Status}, {"name", &d.Name}} {
		s, verr := df.str(f.key, "data."+f.key)
		if verr != nil {
			return verr
		}
		*f.dst = s
	}
	return nil
}
