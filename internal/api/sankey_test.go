package api

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/a-bali/nfvis/internal/config"
	"github.com/a-bali/nfvis/internal/model"
	"github.com/a-bali/nfvis/internal/store"
)

func TestSankeyEndpoint(t *testing.T) {
	cfg := config.Default()
	cfg.Database.Path = filepath.Join(t.TempDir(), "db")
	st, err := store.Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	h := New(cfg, st, nil, slog.New(slog.NewTextHandler(io.Discard, nil)), "test").Handler()
	for _, tc := range []struct {
		query  string
		status int
		code   string
	}{
		{"?dimension=host&metric=flows", 200, ""},
		{"?dimension=interface&metric=packets&from=-1h&to=now", 200, ""},
		{"?dimension=vlan&metric=bytes&from=-1000h&to=-999h", 200, ""},
		{"?metric=bytes", 400, "bad_request"},
		{"?dimension=host&metric=no", 400, "bad_request"},
		{"?dimension=host&metric=bytes&from=bad", 400, "bad_request"},
	} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", "/api/v1/sankey"+tc.query, nil))
		if w.Code != tc.status {
			t.Fatalf("%s: %d %s", tc.query, w.Code, w.Body.String())
		}
		var body map[string]interface{}
		if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
			t.Fatal(err)
		}
		if tc.code != "" {
			if body["error"].(map[string]interface{})["code"] != tc.code {
				t.Fatal(body)
			}
			continue
		}
		if _, ok := body["nodes"].([]interface{}); !ok {
			t.Fatal(body)
		}
		if _, ok := body["links"].([]interface{}); !ok {
			t.Fatal(body)
		}
		if strings.Contains(tc.query, "-1000h") && body["limitation"] == nil {
			t.Fatal(body)
		}
	}
	old := httptest.NewRecorder()
	h.ServeHTTP(old, httptest.NewRequest("GET", "/api/sankey?dimension=host&metric=flows", nil))
	if old.Code != 404 {
		t.Fatalf("old route: %d %s", old.Code, old.Body.String())
	}
	// More than the distinct-pair budget must produce an explicit error, not
	// an apparently complete truncated ranking.
	now := time.Now().UnixMilli()
	_, err = st.DB().Exec(`INSERT INTO flows (received_ms,end_ms,time_source,version,exporter,exporter_ip,src_addr,dst_addr)
		SELECT ?,?,'exported',9,'e','e',CAST(x AS TEXT),'dst'
		FROM (WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x < 10001) SELECT x FROM n)`, now, now)
	if err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/api/v1/sankey?dimension=host&metric=flows", nil))
	var body struct {
		Error struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if w.Code != 422 || body.Error.Code != "query_too_large" || !strings.Contains(body.Error.Message, "narrower time range") {
		t.Fatalf("pair budget: %d %s", w.Code, w.Body.String())
	}
}

func TestSankeyHostHistoricalLabels(t *testing.T) {
	cfg := config.Default()
	cfg.Database.Path = filepath.Join(t.TempDir(), "db")
	st, err := store.Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	now := time.Now().UTC().Truncate(time.Second)
	makeFlow := func(src string, bytes uint64) model.Flow {
		return model.Flow{ReceivedAtMS: now.UnixMilli(), EndMS: now.UnixMilli(), TimeSource: "exported", Version: 9,
			Exporter: "e", ExporterIP: "e", SrcAddr: src, DstAddr: "10.0.0.1", Bytes: bytes, Packets: 1, SrcVLAN: -1, DstVLAN: -1}
	}
	flows := []model.Flow{makeFlow("10.0.0.1", 1000), makeFlow("", 900), makeFlow("10.0.0.2", 800)}
	for i := 0; i < 11; i++ {
		flows = append(flows, makeFlow(fmt.Sprintf("10.0.1.%d", i), uint64(i+1)))
	}
	if err := st.InsertBatch(context.Background(), flows); err != nil {
		t.Fatal(err)
	}
	hour := now.Truncate(time.Hour).UnixMilli()
	for _, h := range []struct {
		host, direction, name string
		stamp                 int64
	}{
		{"10.0.0.1", "source", "old.example", now.UnixMilli() - 100},
		{"10.0.0.1", "source", "new.example", now.UnixMilli() - 50},
		{"10.0.0.1", "source", "", now.UnixMilli()},
		{"10.0.0.1", "destination", "destination.example", now.UnixMilli()},
		{"", "source", "not-a-host.example", now.UnixMilli()},
	} {
		if _, err := st.DB().Exec(`INSERT INTO dns_host_history(hour_ms, host, direction, name, last_ms) VALUES(?,?,?,?,?)`, hour, h.host, h.direction, h.name, h.stamp); err != nil {
			t.Fatal(err)
		}
	}
	// A more recently completed observation outside the requested hour range
	// must not replace the in-range label.
	if _, err := st.DB().Exec(`INSERT INTO dns_host_history(hour_ms, host, direction, name, last_ms) VALUES(?,?,?,?,?)`, hour-3*int64(time.Hour/time.Millisecond), "10.0.0.1", "source", "out-of-range.example", now.UnixMilli()+1000); err != nil {
		t.Fatal(err)
	}
	from, to := now.Add(-time.Hour), now.Add(time.Hour)
	baseline, err := st.Sankey(context.Background(), store.Range{FromMS: from.UnixMilli(), ToMS: to.UnixMilli()}, "host", "bytes")
	if err != nil {
		t.Fatal(err)
	}
	h := New(cfg, st, nil, slog.New(slog.NewTextHandler(io.Discard, nil)), "test").Handler()
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/api/v1/sankey?dimension=host&metric=bytes&from="+from.Format(time.RFC3339)+"&to="+to.Format(time.RFC3339), nil))
	if w.Code != 200 {
		t.Fatalf("status %d: %s", w.Code, w.Body.String())
	}
	var got store.SankeyResult
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got.Links, baseline.Links) {
		t.Fatal("labels changed links")
	}
	found := map[string]bool{}
	for i, n := range got.Nodes {
		before := baseline.Nodes[i]
		if n.ID != before.ID || n.Key != before.Key || n.Value != before.Value || n.Other != before.Other {
			t.Fatalf("identity changed: %+v to %+v", before, n)
		}
		switch {
		case n.Other:
			if n.Label != "Other" {
				t.Fatalf("other label: %+v", n)
			}
			found["other"] = true
		case n.Side == "source" && n.Key == "":
			if n.Label != "Unknown" {
				t.Fatalf("unknown label: %+v", n)
			}
			found["unknown"] = true
		case n.Side == "source" && n.Key == "10.0.0.2":
			if n.Label != n.Key {
				t.Fatalf("missing name: %+v", n)
			}
			found["fallback"] = true
		case n.Key == "10.0.0.1":
			want := "new.example"
			if n.Side == "destination" {
				want = "destination.example"
			}
			if n.Label != want {
				t.Fatalf("%s label: %+v", n.Side, n)
			}
			found[n.Side] = true
		}
	}
	for _, k := range []string{"source", "destination", "unknown", "fallback", "other"} {
		if !found[k] {
			t.Fatalf("missing %s in %+v", k, got.Nodes)
		}
	}
}
