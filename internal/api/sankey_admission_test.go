package api

import (
	"context"
	"database/sql"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/a-bali/nfvis/internal/config"
	"github.com/a-bali/nfvis/internal/store"
)

func TestSankeySharedAdmissionHTTP(t *testing.T) {
	cfg := config.Default()
	cfg.Database.Path = filepath.Join(t.TempDir(), "db")
	st, err := store.Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	h1 := New(cfg, st, nil, log, "test").Handler()
	h2 := New(cfg, st, nil, log, "test").Handler()
	r1, err := st.AcquireSankey(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	r2, err := st.AcquireSankey(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer r1()
	defer r2()
	for _, h := range []http.Handler{h1, h2} {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", "/api/v1/sankey?dimension=host&metric=bytes", nil).WithContext(ctx))
		cancel()
		var body errorResponse
		if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
			t.Fatal(err)
		}
		if w.Code != 503 || body.Error.Code != "query_timeout" {
			t.Fatalf("deadline waiting for shared gate: %d %s", w.Code, w.Body.String())
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	w := httptest.NewRecorder()
	h2.ServeHTTP(w, httptest.NewRequest("GET", "/api/v1/sankey?dimension=host&metric=bytes", nil).WithContext(ctx))
	if w.Code != 408 {
		t.Fatalf("canceled: %d %s", w.Code, w.Body.String())
	}
}

func TestSankeyOverloadResponse(t *testing.T) {
	a := &Server{}
	w := httptest.NewRecorder()
	a.sankeyError(w, context.Background(), store.ErrSankeyOverloaded)
	var body errorResponse
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if w.Code != 503 || body.Error.Code != "query_overloaded" || w.Header().Get("Retry-After") == "" {
		t.Fatalf("overload: %d %s", w.Code, w.Body.String())
	}
}

// blockingWriter models a client whose response body is not being read.
type blockingWriter struct {
	*httptest.ResponseRecorder
	entered chan struct{}
	unblock chan struct{}
}

func (w *blockingWriter) Write(p []byte) (int, error) {
	close(w.entered)
	<-w.unblock
	return w.ResponseRecorder.Write(p)
}

func TestSankeyReleasesBeforeResponseWrite(t *testing.T) {
	for _, databaseError := range []bool{false, true} {
		t.Run(map[bool]string{false: "success", true: "database_error"}[databaseError], func(t *testing.T) {
			cfg := config.Default()
			cfg.Database.Path = filepath.Join(t.TempDir(), "db")
			st, err := store.Open(cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer st.Close()
			if databaseError {
				if err := st.Close(); err != nil {
					t.Fatal(err)
				}
			}
			a := New(cfg, st, nil, slog.New(slog.NewTextHandler(io.Discard, nil)), "test")
			w := &blockingWriter{ResponseRecorder: httptest.NewRecorder(), entered: make(chan struct{}), unblock: make(chan struct{})}
			done := make(chan struct{})
			go func() {
				a.sankey(w, httptest.NewRequest("GET", "/api/v1/sankey?dimension=host&metric=bytes", nil))
				close(done)
			}()
			defer func() {
				close(w.unblock)
				select {
				case <-done:
				case <-time.After(10 * time.Second):
					t.Error("handler did not finish")
				}
			}()
			select {
			case <-w.entered:
			case <-time.After(10 * time.Second):
				t.Fatal("response did not reach Write")
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			r1, err := st.AcquireSankey(ctx)
			if err != nil {
				t.Fatalf("first permit: %v", err)
			}
			defer r1()
			r2, err := st.AcquireSankey(ctx)
			if err != nil {
				t.Fatalf("second permit while response is blocked: %v", err)
			}
			r2()
			select {
			case <-done:
				t.Fatal("response was not blocked")
			default:
			}
		})
	}
}

func TestSankeySaturatedHTTP(t *testing.T) {
	cfg := config.Default()
	cfg.Database.Path = filepath.Join(t.TempDir(), "db")
	st, err := store.Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	h := New(cfg, st, nil, slog.New(slog.NewTextHandler(io.Discard, nil)), "test").Handler()

	// Occupy the pool to hold the two actual HTTP queries in coverage. This is
	// solely a synchronization device, not a claim that the gate reserves a
	// connection against unrelated database workloads.
	var conns []*sql.Conn
	defer func() {
		for _, conn := range conns {
			_ = conn.Close()
		}
	}()
	for i := 0; i < 8; i++ {
		conn, err := st.DB().Conn(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		conns = append(conns, conn)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	responses := make(chan *httptest.ResponseRecorder, 7)
	start := func() {
		go func() {
			w := httptest.NewRecorder()
			h.ServeHTTP(w, httptest.NewRequest("GET", "/api/v1/sankey?dimension=host&metric=bytes", nil).WithContext(ctx))
			responses <- w
		}()
	}
	start()
	start()
	deadline := time.Now().Add(10 * time.Second)
	for st.DB().Stats().WaitCount < 2 {
		if time.Now().After(deadline) {
			t.Fatal("active requests did not reach database pool")
		}
		runtime.Gosched()
	}
	// Of these five requests, four wait in the admission gate and the seventh
	// total request returns overload. No timing assumptions about their order.
	for i := 0; i < 5; i++ {
		start()
	}
	var overloaded *httptest.ResponseRecorder
	select {
	case overloaded = <-responses:
	case <-time.After(10 * time.Second):
		t.Fatal("seventh request did not return overload")
	}
	var body errorResponse
	if err := json.Unmarshal(overloaded.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if overloaded.Code != http.StatusServiceUnavailable || body.Error.Code != "query_overloaded" || overloaded.Header().Get("Retry-After") != "1" {
		t.Fatalf("overload: %d %s", overloaded.Code, overloaded.Body.String())
	}
	cancel()
	for i := 0; i < 6; i++ {
		select {
		case w := <-responses:
			if w.Code != http.StatusRequestTimeout {
				t.Fatalf("canceled request: %d %s", w.Code, w.Body.String())
			}
		case <-time.After(10 * time.Second):
			t.Fatal("canceled request did not finish")
		}
	}
	for _, conn := range conns {
		if err := conn.Close(); err != nil {
			t.Fatal(err)
		}
	}
	conns = nil
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/api/v1/sankey?dimension=host&metric=bytes", nil))
	if w.Code != http.StatusOK {
		t.Fatalf("capacity did not recover: %d %s", w.Code, w.Body.String())
	}
}
