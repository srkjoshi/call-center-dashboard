package event

import (
	"bytes"
	"strconv"
	"unicode/utf8"
)

// storable reports whether body holds only text Postgres can store in text
// and jsonb: valid UTF-8, no NUL byte, no \u0000 escape and no unpaired
// UTF-16 surrogate escape. encoding/json accepts all of these, so without
// this check one such event would fail its whole InsertBatch.
// Malformed escapes are left for the JSON decoder to reject.
func storable(body []byte) bool {
	if !utf8.Valid(body) || bytes.IndexByte(body, 0) >= 0 {
		return false
	}
	for i := 0; i < len(body); i++ {
		if body[i] != '\\' {
			continue
		}
		i++ // the escaped byte; an escaped backslash is skipped whole
		r, ok := uEscape(body[i-1:])
		if !ok {
			continue
		}
		i += 4
		switch {
		case r == 0, r >= 0xDC00 && r <= 0xDFFF:
			return false
		case r >= 0xD800 && r <= 0xDBFF:
			lo, ok := uEscape(body[i+1:])
			if !ok || lo < 0xDC00 || lo > 0xDFFF {
				return false
			}
			i += 6
		}
	}
	return true
}

// uEscape parses a leading \uXXXX escape.
func uEscape(b []byte) (rune, bool) {
	if len(b) < 6 || b[0] != '\\' || b[1] != 'u' {
		return 0, false
	}
	v, err := strconv.ParseUint(string(b[2:6]), 16, 16)
	return rune(v), err == nil
}
