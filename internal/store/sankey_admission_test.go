package store

import (
	"context"
	"errors"
	"runtime"
	"testing"
	"time"

	"github.com/a-bali/nfvis/internal/model"
)

// Wait for admission bookkeeping, not elapsed time; the deadline only guards
// against a deadlock in the test.
func waitSankeyRequests(t *testing.T, st *Store, n int) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for len(st.sankeyRequests) != n {
		if time.Now().After(deadline) {
			t.Fatalf("requests = %d, want %d", len(st.sankeyRequests), n)
		}
		runtime.Gosched()
	}
}

func TestSankeyAdmissionScansAndIngest(t *testing.T) {
	st, _ := testStore(t, 24*time.Hour, 72*time.Hour)
	now := time.Now().UTC()
	if err := st.InsertBatch(context.Background(), []model.Flow{flow(now, "a", "b", 100)}); err != nil {
		t.Fatal(err)
	}
	_, err := st.DB().Exec(`INSERT INTO flows (received_ms,end_ms,time_source,version,exporter,exporter_ip,src_addr,dst_addr,bytes)
		SELECT ?,?,'exported',9,'e','e','a','b',100
		FROM (WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x < 20000) SELECT x FROM n)`, now.UnixMilli(), now.UnixMilli())
	if err != nil {
		t.Fatal(err)
	}
	// Hold real scans after the first row, with their read transactions and pool
	// connections still open. The hook is installed before any goroutines start.
	entered := make(chan struct{}, 2)
	unblock := make(chan struct{})
	st.sankeyScanHook = func(ctx context.Context) {
		entered <- struct{}{}
		select {
		case <-unblock:
		case <-ctx.Done():
		}
	}
	defer close(unblock)
	done := make(chan error, 2)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	for i := 0; i < 2; i++ {
		go func() {
			release, err := st.AcquireSankey(ctx)
			if err == nil {
				defer release()
				_, err = st.Sankey(ctx, Range{now.Add(-time.Hour).UnixMilli(), now.Add(time.Hour).UnixMilli()}, "host", "bytes")
			}
			done <- err
		}()
	}
	for i := 0; i < 2; i++ {
		select {
		case <-entered:
		case <-time.After(10 * time.Second):
			t.Fatal("scan did not start")
		}
	}
	if got := st.DB().Stats().InUse; got != 2 {
		t.Fatalf("in-use connections = %d", got)
	}
	writeCtx, stopWrite := context.WithTimeout(context.Background(), 10*time.Second)
	defer stopWrite()
	if err := st.InsertBatch(writeCtx, []model.Flow{flow(now, "c", "d", 200)}); err != nil {
		t.Fatalf("ingest while scans open: %v", err)
	}

	// Fill all waiting slots while scans hold the active permits.
	waitCtx, cancelWait := context.WithCancel(context.Background())
	waitDone := make(chan error, 4)
	for i := 0; i < 4; i++ {
		go func() {
			release, err := st.AcquireSankey(waitCtx)
			if err == nil {
				release()
			}
			waitDone <- err
		}()
	}
	waitSankeyRequests(t, st, 6)
	if _, err := st.AcquireSankey(context.Background()); !errors.Is(err, ErrSankeyOverloaded) {
		t.Fatalf("overload: %v", err)
	}
	cancelWait()
	for i := 0; i < 4; i++ {
		if err := <-waitDone; !errors.Is(err, context.Canceled) {
			t.Fatalf("waiting cancellation: %v", err)
		}
	}
	waitSankeyRequests(t, st, 2)
	cancel()
	for i := 0; i < 2; i++ {
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatalf("scan cancellation: %v", err)
		}
	}
	waitSankeyRequests(t, st, 0)
	if got := st.DB().Stats().InUse; got != 0 {
		t.Fatalf("connections leaked: %d", got)
	}
	for i := 0; i < 2; i++ {
		release, err := st.AcquireSankey(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		release()
	}
}
