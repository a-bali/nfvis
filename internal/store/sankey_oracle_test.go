package store

import (
	"context"
	"fmt"
	"reflect"
	"sort"
	"testing"
	"time"
)

// This test-only whole-range GROUP BY is an independent oracle on a small,
// bounded fixture. Production must not materialize a whole-range grouping.
func TestSankeyAgainstGroupedOracle(t *testing.T) {
	st, _ := testStore(t, 24*time.Hour, 72*time.Hour)
	now := time.Now().UnixMilli()
	_, err := st.DB().Exec(`INSERT INTO flows (received_ms,end_ms,time_source,version,exporter,exporter_ip,src_addr,dst_addr,input_if,output_if,src_vlan,dst_vlan,bytes,packets)
		SELECT ?,? + x%3,'exported',9,'exp' || x%3,'e','src' || x%29,'dst' || ((x*7)%31),x%13,(x*3)%17,x%19,(x*5)%23,x%11,x%7
		FROM (WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x < 12000) SELECT x FROM n)`, now, now)
	if err != nil {
		t.Fatal(err)
	}
	for _, dim := range []struct{ name, left, right, exp, ls, rs string }{
		{"host", "src_addr", "dst_addr", "''", "source", "destination"},
		{"interface", "CAST(input_if AS TEXT)", "CAST(output_if AS TEXT)", "exporter", "ingress", "egress"},
		{"vlan", "CAST(src_vlan AS TEXT)", "CAST(dst_vlan AS TEXT)", "''", "input", "output"},
	} {
		for _, metric := range []string{"bytes", "packets", "flows"} {
			t.Run(dim.name+"/"+metric, func(t *testing.T) {
				measure := metric
				if metric == "flows" {
					measure = "1"
				}
				q := fmt.Sprintf(`SELECT %s,%s,%s,SUM(%s) FROM flows WHERE end_ms >= ? AND end_ms < ? GROUP BY 1,2,3`, dim.left, dim.right, dim.exp, measure)
				rows, err := st.DB().Query(q, now, now+2)
				if err != nil {
					t.Fatal(err)
				}
				pairs := map[sankeyPair]uint64{}
				left, right := map[sankeyKey]uint64{}, map[sankeyKey]uint64{}
				for rows.Next() {
					var l, r, e string
					var v uint64
					if err := rows.Scan(&l, &r, &e, &v); err != nil {
						t.Fatal(err)
					}
					if v == 0 {
						continue
					}
					lk, rk := sankeyKey{l, e}, sankeyKey{r, e}
					pairs[sankeyPair{lk, rk}] = v
					left[lk] += v
					right[rk] += v
				}
				if err := rows.Err(); err != nil {
					t.Fatal(err)
				}
				rows.Close()
				got, err := st.Sankey(context.Background(), Range{now, now + 2}, dim.name, metric)
				if err != nil {
					t.Fatal(err)
				}
				// Compute the independent side rankings, including tie breaks.
				rank := func(totals map[sankeyKey]uint64, side string) map[sankeyKey]string {
					keys := make([]sankeyKey, 0, len(totals))
					for k := range totals {
						keys = append(keys, k)
					}
					sort.Slice(keys, func(i, j int) bool {
						if totals[keys[i]] != totals[keys[j]] {
							return totals[keys[i]] > totals[keys[j]]
						}
						if keys[i].exporter != keys[j].exporter {
							return keys[i].exporter < keys[j].exporter
						}
						return keys[i].key < keys[j].key
					})
					ids := map[sankeyKey]string{}
					var expected []SankeyNode
					var other uint64
					for i, k := range keys {
						if i >= 10 {
							ids[k] = sankeyID(side, sankeyKey{}, true)
							other += totals[k]
							continue
						}
						id := sankeyID(side, k, false)
						ids[k] = id
						label := k.key
						if (dim.name == "host" && k.key == "") || (dim.name == "interface" && k.key == "0") || (dim.name == "vlan" && k.key == "-1") {
							label = "Unknown"
						}
						expected = append(expected, SankeyNode{ID: id, Label: label, Side: side, Key: k.key, Exporter: k.exporter, Value: totals[k]})
					}
					if len(keys) > 10 {
						expected = append(expected, SankeyNode{ID: sankeyID(side, sankeyKey{}, true), Label: "Other", Side: side, Other: true, Value: other})
					}
					var actual []SankeyNode
					for _, n := range got.Nodes {
						if n.Side == side {
							actual = append(actual, n)
						}
					}
					if !reflect.DeepEqual(actual, expected) {
						t.Fatalf("%s nodes differ\ngot: %+v\nwant: %+v", side, actual, expected)
					}
					return ids
				}
				lids, rids := rank(left, dim.ls), rank(right, dim.rs)
				type edge struct{ l, r string }
				want, actual := map[edge]uint64{}, map[edge]uint64{}
				for p, v := range pairs {
					want[edge{lids[p.source], rids[p.target]}] += v
				}
				for _, l := range got.Links {
					actual[edge{l.Source, l.Target}] += l.Value
				}
				if !reflect.DeepEqual(actual, want) {
					t.Fatalf("links differ\ngot: %v\nwant: %v", actual, want)
				}
			})
		}
	}
}
