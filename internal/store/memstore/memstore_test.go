package memstore

import (
	"testing"

	"callcenter/internal/store"
	"callcenter/internal/store/storetest"
)

func TestContract(t *testing.T) {
	storetest.RunContract(t, func(*testing.T) store.Store { return New() })
}

func TestPing(t *testing.T) {
	if err := New().Ping(t.Context()); err != nil {
		t.Fatal(err)
	}
}
