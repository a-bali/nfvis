package api

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/a-bali/nfvis/internal/config"
	"github.com/a-bali/nfvis/internal/model"
	"github.com/a-bali/nfvis/internal/store"
)

func TestSankeyRetentionSweepHTTP(t *testing.T) {
	cfg := config.Default()
	cfg.Database.Path = filepath.Join(t.TempDir(), "retention.db")
	cfg.Database.Retention.Raw = config.Duration(time.Hour)
	cfg.Database.Retention.Hourly = config.Duration(24 * time.Hour)
	st, err := store.Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	now := time.Now().UTC().Truncate(time.Second)
	old := model.Flow{EndMS: now.Add(-3 * time.Hour).UnixMilli(), TimeSource: "exported", Exporter: "e", SrcAddr: "old", DstAddr: "target", Bytes: 100}
	recent := model.Flow{EndMS: now.Add(-10 * time.Minute).UnixMilli(), TimeSource: "exported", Exporter: "e", SrcAddr: "recent", DstAddr: "target", Bytes: 200}
	if err := st.InsertBatch(context.Background(), []model.Flow{old, recent}); err != nil {
		t.Fatal(err)
	}
	h := New(cfg, st, nil, slog.New(slog.NewTextHandler(io.Discard, nil)), "test").Handler()
	get := func(from, to time.Time) store.SankeyResult {
		t.Helper()
		q := url.Values{"dimension": {"host"}, "metric": {"bytes"}, "from": {from.Format(time.RFC3339)}, "to": {to.Format(time.RFC3339)}}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/v1/sankey?"+q.Encode(), nil))
		if w.Code != http.StatusOK {
			t.Fatalf("%d: %s", w.Code, w.Body.String())
		}
		var got store.SankeyResult
		if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
			t.Fatal(err)
		}
		return got
	}
	check := func(got store.SankeyResult, want uint64, links int, limitation string) {
		t.Helper()
		var total uint64
		for _, link := range got.Links {
			total += link.Value
		}
		if total != want || len(got.Links) != links || !strings.Contains(got.Limitation, limitation) {
			t.Fatalf("got %+v, want total %d links %d limitation %q", got, want, links, limitation)
		}
	}
	from, to := now.Add(-4*time.Hour), now.Add(time.Minute)
	check(get(from, to), 300, 2, "may be incomplete")
	res, err := st.SweepRetention(context.Background(), now)
	if err != nil || res.RawDeleted != 1 {
		t.Fatalf("sweep: %+v, %v", res, err)
	}
	var raw, aggregates int
	if err := st.DB().QueryRow("SELECT COUNT(*) FROM flows").Scan(&raw); err != nil {
		t.Fatal(err)
	}
	if err := st.DB().QueryRow("SELECT COUNT(*) FROM agg_exporter").Scan(&aggregates); err != nil {
		t.Fatal(err)
	}
	if raw != 1 || aggregates != 2 {
		t.Fatalf("raw=%d aggregates=%d", raw, aggregates)
	}
	check(get(from, to), 200, 1, "may be incomplete")
	unavailable := get(from, now.Add(-2*time.Hour))
	check(unavailable, 0, 0, "unavailable")
	if len(unavailable.Nodes) != 0 {
		t.Fatalf("unavailable nodes: %+v", unavailable.Nodes)
	}
}

// Drill-down filters use the raw keys and sides in Sankey, not displayed labels.
func TestSankeyDirectionalFlowDrilldown(t *testing.T) {
	cfg := config.Default()
	cfg.Database.Path = filepath.Join(t.TempDir(), "drilldown.db")
	st, err := store.Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	now := time.Now().UTC().Truncate(time.Second)
	base := model.Flow{EndMS: now.Add(-time.Minute).UnixMilli(), TimeSource: "exported", Exporter: "exp-a", SrcAddr: "10.0.0.1", DstAddr: "10.0.0.2", InputIf: 1, OutputIf: 2, SrcVLAN: 10, DstVLAN: 20, Bytes: 100, Packets: 1}
	otherExporter := base
	otherExporter.Exporter = "exp-b"
	otherExporter.Bytes = 200
	reverse := base
	reverse.SrcAddr, reverse.DstAddr = base.DstAddr, base.SrcAddr
	reverse.InputIf, reverse.OutputIf = 2, 1
	reverse.SrcVLAN, reverse.DstVLAN = 20, 10
	reverse.Bytes = 400
	if err := st.InsertBatch(context.Background(), []model.Flow{base, otherExporter, reverse}); err != nil {
		t.Fatal(err)
	}
	h := New(cfg, st, nil, slog.New(slog.NewTextHandler(io.Discard, nil)), "test").Handler()
	rangeValues := url.Values{"from": {now.Add(-time.Hour).Format(time.RFC3339)}, "to": {now.Add(time.Minute).Format(time.RFC3339)}}
	get := func(endpoint string, q url.Values, result interface{}) {
		t.Helper()
		for k, v := range rangeValues {
			q[k] = v
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/v1/"+endpoint+"?"+q.Encode(), nil))
		if w.Code != 200 {
			t.Fatalf("%s: %d %s", q.Encode(), w.Code, w.Body.String())
		}
		if err := json.Unmarshal(w.Body.Bytes(), result); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		dimension, leftSide, rightSide, left, right, leftFilter, rightFilter string
		want                                                                 uint64
		count                                                                int64
	}{
		{"host", "source", "destination", "10.0.0.1", "10.0.0.2", "src_host", "dst_host", 300, 2},
		{"vlan", "input", "output", "10", "20", "input_vlan", "output_vlan", 300, 2},
		{"interface", "ingress", "egress", "1", "2", "input_interface", "output_interface", 100, 1},
	} {
		t.Run(tc.dimension, func(t *testing.T) {
			var sankey store.SankeyResult
			get("sankey", url.Values{"dimension": {tc.dimension}, "metric": {"bytes"}}, &sankey)
			find := func(side, key string) store.SankeyNode {
				t.Helper()
				for _, n := range sankey.Nodes {
					if n.Side == side && n.Key == key && (tc.dimension != "interface" || n.Exporter == "exp-a") {
						return n
					}
				}
				t.Fatalf("missing %s/%s: %+v", side, key, sankey.Nodes)
				return store.SankeyNode{}
			}
			left, right := find(tc.leftSide, tc.left), find(tc.rightSide, tc.right)
			if left.Value != tc.want || right.Value != tc.want {
				t.Fatalf("node values: %+v %+v", left, right)
			}
			found := false
			for _, link := range sankey.Links {
				if link.Source == left.ID && link.Target == right.ID && link.Value == tc.want {
					found = true
				}
			}
			if !found {
				t.Fatalf("missing link: %+v", sankey.Links)
			}
			filters := url.Values{tc.leftFilter: {left.Key}, tc.rightFilter: {right.Key}}
			if tc.dimension == "interface" {
				filters.Set("exporter", left.Exporter)
			}
			var page store.FlowPage
			for _, node := range []struct{ filter, key string }{{tc.leftFilter, left.Key}, {tc.rightFilter, right.Key}} {
				nodeFilters := url.Values{node.filter: {node.key}}
				if tc.dimension == "interface" {
					nodeFilters.Set("exporter", left.Exporter)
				}
				get("flows", nodeFilters, &page)
				var total uint64
				for _, row := range page.Rows {
					total += row.Bytes
				}
				if page.Total != tc.count || total != tc.want {
					t.Fatalf("node drilldown %s: %+v", node.filter, page)
				}
			}
			get("flows", filters, &page)
			var bytes uint64
			for _, row := range page.Rows {
				bytes += row.Bytes
			}
			if page.Total != tc.count || bytes != tc.want {
				t.Fatalf("drilldown: %+v", page)
			}
			// Reversing just one directional predicate must not match the link.
			filters.Set(tc.rightFilter, left.Key)
			get("flows", filters, &page)
			if page.Total != 0 || len(page.Rows) != 0 {
				t.Fatalf("wrong side matched: %+v", page)
			}
			if tc.dimension == "interface" {
				// Interface indices alone are ambiguous across exporters.
				filters.Set(tc.rightFilter, right.Key)
				filters.Del("exporter")
				get("flows", filters, &page)
				if page.Total != 2 {
					t.Fatalf("ambiguous interface: %+v", page)
				}
			}
		})
	}
}

func TestSankeyErrorContracts(t *testing.T) {
	cfg := config.Default()
	cfg.Database.Path = filepath.Join(t.TempDir(), "errors.db")
	st, err := store.Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	h := New(cfg, st, nil, slog.New(slog.NewTextHandler(io.Discard, nil)), "test").Handler()
	check := func(req *http.Request, status int, code, message string) {
		t.Helper()
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		var body errorResponse
		if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
			t.Fatalf("%d %s: %v", w.Code, w.Body.String(), err)
		}
		if w.Code != status || body.Error.Code != code || !strings.Contains(body.Error.Message, message) || !strings.HasPrefix(w.Header().Get("Content-Type"), "application/json") {
			t.Fatalf("%s: %d %+v", req.URL, w.Code, body)
		}
	}
	for _, tc := range []struct{ query, message string }{
		{"dimension=no&metric=bytes", "dimension must be"},
		{"dimension=host", "metric must be"},
		{"dimension=host&metric=bytes&to=bad", "to: invalid RFC3339"},
		{"dimension=host&metric=bytes&from=2024-01-01T00:00:00Z&to=2024-01-01T00:00:00Z", "from must be before to"},
		{"dimension=host&metric=bytes&from=2025-01-01T00:00:00Z&to=2024-01-01T00:00:00Z", "from must be before to"},
		{"dimension=host&metric=bytes&from=2020-01-01T00:00:00Z&to=2022-01-01T00:00:00Z", "range cannot exceed"},
	} {
		t.Run(tc.message+tc.query, func(t *testing.T) {
			check(httptest.NewRequest("GET", "/api/v1/sankey?"+tc.query, nil), 400, "bad_request", tc.message)
		})
	}
	ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	check(httptest.NewRequest("GET", "/api/v1/sankey?dimension=host&metric=bytes", nil).WithContext(ctx), 503, "query_timeout", "narrower time range")
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	check(httptest.NewRequest("GET", "/api/v1/sankey?dimension=host&metric=bytes", nil), 500, "database", "sankey query failed")
}
