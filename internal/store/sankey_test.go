package store

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/a-bali/nfvis/internal/model"
)

func TestSankeyRanksSidesAndPreservesPairs(t *testing.T) {
	st, _ := testStore(t, 24*time.Hour, 72*time.Hour)
	now := time.Now().UTC().Truncate(time.Second)
	var flows []model.Flow
	for i := 0; i < 12; i++ {
		f := flow(now, fmt.Sprintf("src%02d", i), fmt.Sprintf("dst%02d", 11-i), uint64(1200-i*100))
		f.Packets = uint64(i + 1)
		flows = append(flows, f)
	}
	// Exactly at the exclusive boundary must not contribute.
	flows = append(flows, flow(now.Add(time.Hour), "excluded", "excluded", 99999))
	if err := st.InsertBatch(context.Background(), flows); err != nil {
		t.Fatal(err)
	}
	rng := Range{now.Add(-time.Hour).UnixMilli(), now.Add(time.Hour).UnixMilli()}
	for _, metric := range []string{"bytes", "packets", "flows"} {
		result, err := st.Sankey(context.Background(), rng, "host", metric)
		if err != nil {
			t.Fatal(err)
		}
		if len(result.Nodes) != 22 {
			t.Fatalf("%s nodes: %+v", metric, result.Nodes)
		}
		ids := map[string]SankeyNode{}
		var left, right uint64
		for _, n := range result.Nodes {
			if _, ok := ids[n.ID]; ok {
				t.Fatal("duplicate id")
			}
			ids[n.ID] = n
			if n.Side == "source" {
				left += n.Value
			} else {
				right += n.Value
			}
		}
		var linkSum uint64
		for _, l := range result.Links {
			if ids[l.Source].Side != "source" || ids[l.Target].Side != "destination" {
				t.Fatalf("bad edge: %+v", l)
			}
			linkSum += l.Value
		}
		if left != right || left != linkSum {
			t.Fatalf("totals: %d %d %d", left, right, linkSum)
		}
		if metric == "flows" {
			if left != 12 {
				t.Fatalf("flows %d", left)
			}
			// Every key ties; lexical ordering selects 00..09 independently on
			// both sides, with cross-side relationships preserved through Other.
			for i := 0; i < 10; i++ {
				if result.Nodes[i].Key != fmt.Sprintf("src%02d", i) || result.Nodes[11+i].Key != fmt.Sprintf("dst%02d", i) {
					t.Fatalf("tie ordering: %+v", result.Nodes)
				}
			}
			if !result.Nodes[10].Other || result.Nodes[10].Value != 2 || !result.Nodes[21].Other || result.Nodes[21].Value != 2 {
				t.Fatalf("tie Other: %+v", result.Nodes)
			}
			for _, link := range result.Links {
				src, dst := ids[link.Source], ids[link.Target]
				if src.Other && dst.Other {
					t.Fatalf("unexpected Other-to-Other link: %+v", link)
				}
			}
		}
		if metric == "bytes" {
			var otherLeft, otherRight uint64
			for _, n := range result.Nodes {
				if n.Other && n.Side == "source" {
					otherLeft = n.Value
				}
				if n.Other && n.Side == "destination" {
					otherRight = n.Value
				}
			}
			if otherLeft != 300 || otherRight != 300 {
				t.Fatalf("other totals: %d %d", otherLeft, otherRight)
			}
			for _, link := range result.Links {
				src, dst := ids[link.Source], ids[link.Target]
				if src.Key == "src00" && (dst.Key != "dst11" || link.Value != 1200) {
					t.Fatalf("wrong relationship: %+v %+v %+v", src, dst, link)
				}
			}
		}
	}
}

func TestSankeyDimensionsCoverageAndLimit(t *testing.T) {
	st, _ := testStore(t, time.Hour, 72*time.Hour)
	now := time.Now().UTC().Truncate(time.Second)
	f := flow(now, "", "dest", 500)
	f.InputIf = 0
	f.SrcVLAN = -1
	g := flow(now, "b", "c", 200)
	g.Exporter = "another"
	if err := st.InsertBatch(context.Background(), []model.Flow{f, g}); err != nil {
		t.Fatal(err)
	}
	rng := Range{now.Add(-2 * time.Hour).UnixMilli(), now.Add(time.Hour).UnixMilli()}
	for _, dim := range []string{"host", "interface", "vlan"} {
		r, err := st.Sankey(context.Background(), rng, dim, "bytes")
		if err != nil {
			t.Fatal(err)
		}
		if r.Limitation == "" || len(r.Links) != 2 {
			t.Fatalf("%s: %+v", dim, r)
		}
		if dim == "interface" {
			var found bool
			for _, n := range r.Nodes {
				if n.Key == "0" && n.Exporter == f.Exporter && n.Label == "Unknown" {
					found = true
				}
			}
			if !found {
				t.Fatalf("interfaces: %+v", r.Nodes)
			}
		}
	}
	old := Range{now.Add(-5 * time.Hour).UnixMilli(), now.Add(-4 * time.Hour).UnixMilli()}
	r, err := st.Sankey(context.Background(), old, "host", "flows")
	if err != nil || r.Limitation == "" || len(r.Nodes) != 0 {
		t.Fatalf("old: %+v %v", r, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := st.Sankey(ctx, rng, "host", "flows"); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel: %v", err)
	}
}

func TestSankeyManyRowsFewPairs(t *testing.T) {
	st, _ := testStore(t, 24*time.Hour, 72*time.Hour)
	now := time.Now().UnixMilli()
	const n = 110000
	// Identical timestamps exercise the streaming range scan.
	_, err := st.DB().Exec(`INSERT INTO flows (received_ms,end_ms,time_source,version,exporter,exporter_ip,src_addr,dst_addr,bytes,packets)
		SELECT ?,?,'exported',9,'e','e',CASE WHEN x % 2 = 0 THEN 'a' ELSE 'b' END,'target',2,3
		FROM (WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x < ?) SELECT x FROM n)`, now, now, n)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		metric string
		value  uint64
	}{{"flows", n}, {"bytes", n * 2}, {"packets", n * 3}} {
		r, err := st.Sankey(context.Background(), Range{now, now + 1}, "host", tc.metric)
		if err != nil {
			t.Fatal(err)
		}
		if len(r.Nodes) != 3 || len(r.Links) != 2 || r.Nodes[2].Value != tc.value {
			t.Fatalf("%s: %+v", tc.metric, r)
		}
		if r.Links[0].Value+r.Links[1].Value != tc.value {
			t.Fatalf("%s links: %+v", tc.metric, r.Links)
		}
	}
	// Pause after a real row is scanned, with the transaction still open.
	entered := make(chan struct{})
	st.sankeyScanHook = func(ctx context.Context) {
		close(entered)
		<-ctx.Done()
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := st.Sankey(ctx, Range{now, now + 1}, "host", "bytes")
		done <- err
	}()
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("scan did not start")
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("in-flight cancellation: %v", err)
	}
}

func TestSankeyPairBudget(t *testing.T) {
	st, _ := testStore(t, 24*time.Hour, 72*time.Hour)
	now := time.Now().UnixMilli()
	_, err := st.DB().Exec(`INSERT INTO flows (received_ms,end_ms,time_source,version,exporter,exporter_ip,src_addr,dst_addr,bytes)
		SELECT ?,?,'exported',9,'e','e',CAST(x AS TEXT),'dst',CASE WHEN x <= ? THEN 1 ELSE 0 END
		FROM (WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x < ?) SELECT x FROM n)`, now, now, maxSankeyPairs, maxSankeyPairs*2)
	if err != nil {
		t.Fatal(err)
	}
	rng := Range{now - 1, now + 1}
	r, err := st.Sankey(context.Background(), rng, "host", "bytes")
	if err != nil {
		t.Fatalf("exactly 10000 nonzero pairs plus zero pairs: %v", err)
	}
	if len(r.Nodes) != 12 || r.Nodes[10].Value != maxSankeyPairs-10 || r.Nodes[11].Value != maxSankeyPairs {
		t.Fatalf("boundary totals: %+v", r.Nodes)
	}
	_, err = st.Sankey(context.Background(), rng, "host", "flows")
	if !errors.Is(err, ErrSankeyTooLarge) {
		t.Fatalf("budget: %v", err)
	}
}

func TestSankeyLargeIntegerAndOverflow(t *testing.T) {
	st, _ := testStore(t, 24*time.Hour, 72*time.Hour)
	now := time.Now().UnixMilli()
	_, err := st.DB().Exec(`INSERT INTO flows (received_ms,end_ms,time_source,version,exporter,exporter_ip,src_addr,dst_addr,bytes)
		VALUES (?,?,'exported',9,'e','e','a','b',9223372036854775807),
		       (?,?,'exported',9,'e','e','a','b',9223372036854775807)`, now, now, now, now)
	if err != nil {
		t.Fatal(err)
	}
	rng := Range{now, now + 1}
	r, err := st.Sankey(context.Background(), rng, "host", "bytes")
	if err != nil || len(r.Links) != 1 || r.Links[0].Value != ^uint64(0)-1 {
		t.Fatalf("large exact sum: %+v, %v", r, err)
	}
	_, err = st.DB().Exec(`INSERT INTO flows (received_ms,end_ms,time_source,version,exporter,exporter_ip,src_addr,dst_addr,bytes)
		VALUES (?,?,'exported',9,'e','e','a','b',2)`, now, now)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = st.Sankey(context.Background(), rng, "host", "bytes"); err == nil {
		t.Fatal("expected overflow error")
	}
}
