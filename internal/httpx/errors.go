// Package httpx holds JSON response helpers and HTTP middleware.
package httpx

import (
	"bytes"
	"encoding/json"
	"net/http"
)

type errorDetail struct {
	Code    string `json:"code"`
	Message string `json:"message"`
	Field   string `json:"field,omitempty"`
}

type errorBody struct {
	Error errorDetail `json:"error"`
}

// WriteJSON writes v as JSON with the given status. If v cannot be encoded
// it writes a 500 internal error instead.
func WriteJSON(w http.ResponseWriter, status int, v any) {
	var buf bytes.Buffer
	if err := json.NewEncoder(&buf).Encode(v); err != nil {
		buf.Reset()
		// errorBody always encodes.
		_ = json.NewEncoder(&buf).Encode(errorBody{errorDetail{Code: "internal", Message: "internal error"}})
		status = http.StatusInternalServerError
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(buf.Bytes())
}

// WriteError writes {"error":{"code","message","field"}}; field is omitted when empty.
func WriteError(w http.ResponseWriter, status int, code, field, message string) {
	WriteJSON(w, status, errorBody{errorDetail{Code: code, Message: message, Field: field}})
}
