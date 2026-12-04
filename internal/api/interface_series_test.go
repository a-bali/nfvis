package api

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"testing"
	"time"

	"github.com/a-bali/nfvis/internal/config"
	"github.com/a-bali/nfvis/internal/model"
	"github.com/a-bali/nfvis/internal/store"
)

func TestInterfaceTimeseriesOmitsPartialBuckets(t *testing.T) {
	cfg := config.Default()
	cfg.Database.Path = filepath.Join(t.TempDir(), "nfvis.db")
	st, err := store.Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	// Each export covers 61 seconds but lands in the first three seconds
	// of its end-time bucket. That is not three seconds of traffic.
	minute := time.Now().UTC().Truncate(time.Hour).Add(-2 * time.Hour)
	const bytes = 2486095500
	for i := range 3 {
		end := minute.Add(time.Duration(i)*time.Minute + 3*time.Second)
		if err := st.InsertBatch(context.Background(), []model.Flow{{
			Exporter: "192.0.2.1", InputIf: 1, OutputIf: 1, Bytes: bytes, Packets: 1657397,
			StartMS: end.Add(-61 * time.Second).UnixMilli(), EndMS: end.UnixMilli(), ReceivedAtMS: end.UnixMilli(),
		}}); err != nil {
			t.Fatal(err)
		}
	}
	handler := New(cfg, st, nil, slog.New(slog.NewTextHandler(io.Discard, nil)), "test").Handler()
	for _, tc := range []struct {
		name     string
		from, to time.Duration
		want     []time.Duration
	}{
		{"clipped_on_both_sides", time.Second, 2*time.Minute + 6*time.Second, []time.Duration{time.Minute}},
		{"after_the_bucket_closes", time.Minute, 3 * time.Minute, []time.Duration{time.Minute, 2 * time.Minute}},
		{"short_window", 2 * time.Minute, 2*time.Minute + 6*time.Second, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			query := url.Values{
				"from": {minute.Add(tc.from).Format(time.RFC3339)}, "to": {minute.Add(tc.to).Format(time.RFC3339)},
				"exporter": {"192.0.2.1"}, "if_index": {"1"},
			}
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, httptest.NewRequest("GET", "/api/v1/interface-timeseries?"+query.Encode(), nil))
			if rec.Code != 200 {
				t.Fatalf("status %d: %s", rec.Code, rec.Body.String())
			}
			var result store.InterfaceSeries
			if err := json.Unmarshal(rec.Body.Bytes(), &result); err != nil {
				t.Fatal(err)
			}
			for _, points := range [][]store.Point{result.Ingress, result.Egress} {
				if len(points) != len(tc.want) {
					t.Fatalf("expected %d complete buckets, got %+v", len(tc.want), points)
				}
				for i, p := range points {
					if p.BucketMS != minute.Add(tc.want[i]).UnixMilli() || p.DurationMS != 60000 || p.Bytes != bytes || p.Flows != 1 {
						t.Fatalf("unexpected bucket %d: %+v", i, p)
					}
				}
			}
		})
	}
}

func TestInterfaceTimeseries(t *testing.T) {
	cfg := config.Default()
	cfg.Database.Path = filepath.Join(t.TempDir(), "nfvis.db")
	st, err := store.Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	end := time.Now().UTC().Truncate(time.Minute).Add(-time.Minute)
	start := end.Add(-6 * time.Hour)
	var flows []model.Flow
	for _, ts := range []time.Time{start, start.Add(time.Hour), end.Add(-10 * time.Second)} {
		add := func(exporter string, in, out uint32, bytes, packets uint64) {
			flows = append(flows, model.Flow{Exporter: exporter, InputIf: in, OutputIf: out, EndMS: ts.UnixMilli(), ReceivedAtMS: ts.UnixMilli(), Bytes: bytes, Packets: packets})
		}
		add("192.0.2.1", 1, 2, 600, 6)
		add("192.0.2.1", 2, 1, 120, 2)
		add("192.0.2.1", 1, 1, 30, 1) // Both directions, not a net total.
		add("192.0.2.1", 2, 3, 5000, 5)
		add("192.0.2.2", 1, 2, 999, 9)
	}
	if err := st.InsertBatch(context.Background(), flows); err != nil {
		t.Fatal(err)
	}
	handler := New(cfg, st, nil, slog.New(slog.NewTextHandler(io.Discard, nil)), "test").Handler()
	query := url.Values{"from": {start.Format(time.RFC3339)}, "to": {end.Format(time.RFC3339)}, "exporter": {"192.0.2.1"}, "if_index": {"1"}}
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest("GET", "/api/v1/interface-timeseries?"+query.Encode(), nil))
	if rec.Code != 200 {
		t.Fatalf("status %d: %s", rec.Code, rec.Body.String())
	}
	var result struct{ Ingress, Egress []store.Point }
	if err := json.Unmarshal(rec.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	if len(result.Ingress) == 0 || len(result.Ingress) != len(result.Egress) {
		t.Fatalf("unaligned results: %+v", result)
	}
	var in, out [3]uint64
	if len(result.Ingress) != 360 {
		t.Fatalf("six-hour chart should contain 360 complete minute buckets; got %d", len(result.Ingress))
	}
	for i, p := range result.Ingress {
		q := result.Egress[i]
		if p.BucketMS != q.BucketMS || p.DurationMS != q.DurationMS || p.DurationMS <= 0 {
			t.Fatalf("buckets differ: %+v %+v", p, q)
		}
		if i > 0 && result.Ingress[i-1].BucketMS >= p.BucketMS {
			t.Fatal("bucket order is not increasing")
		}
		if p.DurationMS != 60000 || p.BucketMS != start.Add(time.Duration(i)*time.Minute).UnixMilli() {
			t.Fatalf("six-hour chart has a gap or non-minute bucket at %d: %+v", i, p)
		}
		in[0] += p.Bytes
		in[1] += p.Packets
		in[2] += p.Flows
		out[0] += q.Bytes
		out[1] += q.Packets
		out[2] += q.Flows
	}
	if in != [3]uint64{1890, 21, 6} || out != [3]uint64{450, 9, 6} {
		t.Fatalf("wrong direction totals: %v %v", in, out)
	}
	// A longer window uses complete hourly rollups throughout. Align the
	// fixture's outer bounds so all three records remain in the selection.
	query.Set("from", start.Add(-31*24*time.Hour).Truncate(time.Hour).Format(time.RFC3339))
	query.Set("to", end.Truncate(time.Hour).Add(time.Hour).Format(time.RFC3339))
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest("GET", "/api/v1/interface-timeseries?"+query.Encode(), nil))
	if rec.Code != 200 {
		t.Fatalf("hourly chart status %d: %s", rec.Code, rec.Body.String())
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	for i, series := range [][]store.Point{result.Ingress, result.Egress} {
		var total uint64
		for _, p := range series {
			if p.DurationMS != 3600000 || p.BucketMS%3600000 != 0 {
				t.Fatalf("long chart contains non-hourly point: %+v", p)
			}
			total += p.Bytes
		}
		if want := []uint64{1890, 450}[i]; total != want {
			t.Fatalf("long chart direction %d: got %d bytes, want %d", i, total, want)
		}
	}
	query.Set("if_index", "0")
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest("GET", "/api/v1/interface-timeseries?"+query.Encode(), nil))
	if rec.Code != 400 {
		t.Fatalf("zero ifIndex: status %d", rec.Code)
	}
}

// The production failure this feature exists for, end to end: the firewall's
// exports arrive under an address that is not its configured one, because a
// load-balancer hop rewrites the source. A block in `exporters[].address` claims
// that address, the decoder labels the flows, and the chart addressed by the
// exporter label therefore returns data.
func TestInterfaceTimeseriesByLabelResolvesCoveredAddress(t *testing.T) {
	cfg := config.Default()
	cfg.Database.Path = filepath.Join(t.TempDir(), "nfvis.db")
	cfg.Exporters = []config.Exporter{{
		Address:    config.AddressList{"192.168.1.1", "10.244.0.0/8"},
		Label:      "opnsense",
		Interfaces: map[uint32]string{1: "wan", 2: "lan"},
	}}
	st, err := store.Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	end := time.Now().UTC().Truncate(time.Minute).Add(-2 * time.Minute)
	// The flow arrives from the hop's address, inside the configured block.
	if err := st.InsertBatch(context.Background(), []model.Flow{
		{Exporter: "10.244.0.92", InputIf: 1, OutputIf: 2, Bytes: 900, Packets: 9,
			EndMS: end.UnixMilli(), ReceivedAtMS: end.UnixMilli()},
		{Exporter: "10.244.0.92", InputIf: 2, OutputIf: 1, Bytes: 300, Packets: 3,
			EndMS: end.UnixMilli(), ReceivedAtMS: end.UnixMilli()},
	}); err != nil {
		t.Fatal(err)
	}
	handler := New(cfg, st, nil, slog.New(slog.NewTextHandler(io.Discard, nil)), "test").Handler()

	// /api/v1/exporters reports the configured entry as live, even though none of
	// its literal addresses ever arrived.
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest("GET", "/api/v1/exporters", nil))
	if rec.Code != 200 {
		t.Fatalf("exporters status %d: %s", rec.Code, rec.Body.String())
	}
	var listed struct {
		Exporters []struct {
			Label             string   `json:"label"`
			Address           string   `json:"address"`
			Addresses         []string `json:"addresses"`
			Observed          bool     `json:"observed"`
			ObservedAddresses []string `json:"observed_addresses"`
		} `json:"exporters"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &listed); err != nil {
		t.Fatal(err)
	}
	if len(listed.Exporters) != 1 {
		t.Fatalf("expected one exporter, got %+v", listed.Exporters)
	}
	got := listed.Exporters[0]
	if !got.Observed || len(got.ObservedAddresses) != 1 || got.ObservedAddresses[0] != "10.244.0.92" {
		t.Fatalf("exporter not reported live: %+v", got)
	}
	if len(got.Addresses) != 2 || got.Addresses[1] != "10.244.0.0/8" {
		t.Fatalf("addresses not echoed: %+v", got.Addresses)
	}

	// The chart, addressed only by label and index, has data.
	query := url.Values{
		"from": {end.Add(-time.Minute).Format(time.RFC3339)}, "to": {end.Add(2 * time.Minute).Format(time.RFC3339)},
		"label": {"opnsense"}, "if_index": {"1"},
	}
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest("GET", "/api/v1/interface-timeseries?"+query.Encode(), nil))
	if rec.Code != 200 {
		t.Fatalf("label chart status %d: %s", rec.Code, rec.Body.String())
	}
	var result store.InterfaceSeries
	if err := json.Unmarshal(rec.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	var in, out uint64
	for _, p := range result.Ingress {
		in += p.Bytes
	}
	for _, p := range result.Egress {
		out += p.Bytes
	}
	if in != 900 || out != 300 {
		t.Fatalf("label chart ingress=%d egress=%d, want 900/300", in, out)
	}

	// A label nobody configured stays an empty series rather than an error, so the
	// chart can say "no traffic" without an error banner.
	query.Set("label", "unknown-device")
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest("GET", "/api/v1/interface-timeseries?"+query.Encode(), nil))
	if rec.Code != 200 {
		t.Fatalf("unknown label status %d: %s", rec.Code, rec.Body.String())
	}
}
