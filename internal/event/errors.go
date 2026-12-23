package event

import "errors"

// Error codes carried by ValidationError.Code; they match the HTTP error body codes.
const (
	CodeInvalidJSON  = "invalid_json"
	CodeMissingField = "missing_field"
	CodeInvalidField = "invalid_field"
)

// ErrUnknownType is returned by Decode for a well-formed envelope whose type is not registered.
var ErrUnknownType = errors.New("unknown event type")

// ValidationError describes why a webhook body was rejected.
type ValidationError struct {
	Code    string
	Field   string
	Message string
}

func (e *ValidationError) Error() string {
	if e.Field == "" {
		return e.Message
	}
	return e.Field + ": " + e.Message
}

func missing(field string) *ValidationError {
	return &ValidationError{Code: CodeMissingField, Field: field, Message: "required"}
}

func invalid(field, msg string) *ValidationError {
	return &ValidationError{Code: CodeInvalidField, Field: field, Message: msg}
}
