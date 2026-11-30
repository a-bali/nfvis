package store

import (
	"context"
	"testing"
	"time"
)

func TestSankeyWaitingRequestProceeds(t *testing.T) {
	st, _ := testStore(t, 24*time.Hour, 72*time.Hour)
	r1, err := st.AcquireSankey(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	r2, err := st.AcquireSankey(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer r2()
	admitted := make(chan func(), 1)
	go func() { release, _ := st.AcquireSankey(context.Background()); admitted <- release }()
	waitSankeyRequests(t, st, 3)
	select {
	case <-admitted:
		t.Fatal("waiter admitted while both slots occupied")
	default:
	}
	r1()
	select {
	case release := <-admitted:
		release()
	case <-time.After(10 * time.Second):
		t.Fatal("waiter did not proceed")
	}
	waitSankeyRequests(t, st, 1)
}
