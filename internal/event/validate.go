package event

import "strings"

// validators is the registry: a new event type is one entry.
var validators = map[Type]func(*Event) *ValidationError{
	CallQueued: func(e *Event) *ValidationError {
		return needCall(e)
	},
	CallRinging: func(e *Event) *ValidationError {
		return first(needCall(e), needAgent(e))
	},
	CallAnswered: func(e *Event) *ValidationError {
		return first(needCall(e), needAgent(e))
	},
	CallEnded: func(e *Event) *ValidationError {
		return first(needCall(e), oneOf("data.reason", e.Data.Reason, "completed", "abandoned"))
	},
	AgentStatusChanged: func(e *Event) *ValidationError {
		return first(needAgent(e), oneOf("data.status", e.Data.Status, "available", "on_call", "break", "offline"))
	},
}

func first(errs ...*ValidationError) *ValidationError {
	for _, e := range errs {
		if e != nil {
			return e
		}
	}
	return nil
}

func needCall(e *Event) *ValidationError {
	if e.CallID == "" {
		return missing("call_id")
	}
	return nil
}

func needAgent(e *Event) *ValidationError {
	if e.AgentID == "" {
		return missing("agent_id")
	}
	return nil
}

func oneOf(field, val string, allowed ...string) *ValidationError {
	if val == "" {
		return missing(field)
	}
	for _, a := range allowed {
		if val == a {
			return nil
		}
	}
	return invalid(field, "must be one of "+strings.Join(allowed, ", "))
}
