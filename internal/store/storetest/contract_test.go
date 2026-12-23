package storetest

import (
	"errors"
	"fmt"
	"testing"
)

type recorder struct{ msgs []string }

func (r *recorder) Helper() {}
func (r *recorder) Fatalf(format string, args ...any) {
	r.msgs = append(r.msgs, fmt.Sprintf(format, args...))
}

func TestAssertionsReportFailures(t *testing.T) {
	r := &recorder{}
	noErr(r, nil)
	equal(r, "same", 1, 1)
	if len(r.msgs) != 0 {
		t.Fatalf("passing assertions reported %v", r.msgs)
	}
	noErr(r, errors.New("boom"))
	equal(r, "n", 1, 2)
	want := []string{"unexpected error: boom", "n: got 1, want 2"}
	if fmt.Sprint(r.msgs) != fmt.Sprint(want) {
		t.Fatalf("got %q, want %q", r.msgs, want)
	}
}
