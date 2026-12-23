package store_test

import (
	"context"
	"errors"
	"slices"
	"testing"

	"callcenter/internal/store"
)

type recordingNotifier struct {
	runs []string
	err  error
}

func (n *recordingNotifier) Notify(_ context.Context, runID string) error {
	n.runs = append(n.runs, runID)
	return n.err
}

func TestMultiNotifier_CallsAllAndJoinsErrors(t *testing.T) {
	errA, errC := errors.New("a down"), errors.New("c down")
	a, b, c := &recordingNotifier{err: errA}, &recordingNotifier{}, &recordingNotifier{err: errC}
	err := store.MultiNotifier(a, b, c).Notify(t.Context(), "r1")
	for i, n := range []*recordingNotifier{a, b, c} {
		if !slices.Equal(n.runs, []string{"r1"}) {
			t.Errorf("notifier %d got %v, want [r1]", i, n.runs)
		}
	}
	if !errors.Is(err, errA) || !errors.Is(err, errC) {
		t.Errorf("err = %v, want both failures joined", err)
	}
}

func TestMultiNotifier_NilWhenAllSucceed(t *testing.T) {
	if err := store.MultiNotifier(&recordingNotifier{}, &recordingNotifier{}).Notify(t.Context(), "r1"); err != nil {
		t.Fatalf("err = %v", err)
	}
}

func TestNotifierFunc(t *testing.T) {
	var got string
	want := errors.New("x")
	err := store.NotifierFunc(func(_ context.Context, runID string) error { got = runID; return want }).Notify(t.Context(), "r9")
	if got != "r9" || !errors.Is(err, want) {
		t.Fatalf("got %q, %v", got, err)
	}
}
