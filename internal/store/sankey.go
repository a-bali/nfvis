package store

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"time"
)

// ErrSankeyTooLarge means an exact ranking would exceed the distinct pair budget.
var ErrSankeyTooLarge = errors.New("sankey distinct pair budget exceeded")

// ErrSankeyOverloaded means both the active and waiting request slots are full.
var ErrSankeyOverloaded = errors.New("sankey request queue full")

const (
	maxSankeyPairs    = 10000
	maxSankeyActive   = 2
	maxSankeyRequests = 6 // two active and at most four waiting
)

// AcquireSankey admits the database work of an HTTP request, including coverage
// and label lookups. Call the returned release exactly once before writing the
// response. Servers sharing a Store share its gate; the normal app opens one
// Store. Separate Stores and processes are not coordinated. This limits Sankey
// competition for the pool; it does not reserve a connection for ingestion
// against other workloads. Direct Store.Sankey callers arrange their own admission.
func (s *Store) AcquireSankey(ctx context.Context) (func(), error) {
	s.sankeyGateOnce.Do(func() {
		s.sankeySlots = make(chan struct{}, maxSankeyActive)
		s.sankeyRequests = make(chan struct{}, maxSankeyRequests)
	})
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	select {
	case s.sankeyRequests <- struct{}{}:
	default:
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return nil, ErrSankeyOverloaded
	}
	select {
	case s.sankeySlots <- struct{}{}:
		if err := ctx.Err(); err != nil {
			<-s.sankeySlots
			<-s.sankeyRequests
			return nil, err
		}
		return func() { <-s.sankeySlots; <-s.sankeyRequests }, nil
	case <-ctx.Done():
		<-s.sankeyRequests
		return nil, ctx.Err()
	}
}

type SankeyNode struct {
	ID       string `json:"id"`
	Label    string `json:"label"`
	Side     string `json:"side"`
	Key      string `json:"key"`
	Exporter string `json:"exporter,omitempty"`
	Other    bool   `json:"other"`
	Value    uint64 `json:"value"`
}

type SankeyLink struct {
	Source string `json:"source"`
	Target string `json:"target"`
	Value  uint64 `json:"value"`
}

type SankeyResult struct {
	Dimension  string       `json:"dimension"`
	Metric     string       `json:"metric"`
	Nodes      []SankeyNode `json:"nodes"`
	Links      []SankeyLink `json:"links"`
	Limitation string       `json:"limitation,omitempty"`
}

type sankeyKey struct{ key, exporter string }
type sankeyPair struct{ source, target sankeyKey }

func sankeyID(side string, key sankeyKey, other bool) string {
	// Encoding a tuple avoids collisions even when exporter or key contains delimiters.
	b, _ := json.Marshal([]interface{}{side, key.key, key.exporter, other})
	return base64.RawURLEncoding.EncodeToString(b)
}

func sankeyAdd(m map[sankeyKey]uint64, k sankeyKey, v uint64) error {
	if math.MaxUint64-m[k] < v {
		return errors.New("sankey metric overflow")
	}
	m[k] += v
	return nil
}

// Sankey aggregates only retained raw records. It rejects oversized queries rather
// than presenting a truncated scan as a complete top-ten ranking.
func (s *Store) Sankey(ctx context.Context, r Range, dimension, metric string) (SankeyResult, error) {
	result := SankeyResult{Dimension: dimension, Metric: metric, Nodes: []SankeyNode{}, Links: []SankeyLink{}}
	var left, right, exporter string
	switch dimension {
	case "host":
		left, right, exporter = "src_addr", "dst_addr", "''"
	case "interface":
		left, right, exporter = "CAST(input_if AS TEXT)", "CAST(output_if AS TEXT)", "exporter"
	case "vlan":
		left, right, exporter = "CAST(src_vlan AS TEXT)", "CAST(dst_vlan AS TEXT)", "''"
	default:
		return result, errors.New("invalid sankey dimension")
	}
	var measure string
	switch metric {
	case "bytes", "packets":
		measure = metric
	case "flows":
		measure = "1"
	default:
		return result, errors.New("invalid sankey metric")
	}
	from, rawFrom, available, err := s.rawFlowStart(ctx, r)
	if err != nil {
		return result, err
	}
	// Old rows can linger after a partial retention sweep; their oldest timestamp
	// does not prove the rest of the expired interval is complete.
	cutoff := time.Now().UnixMilli() - s.cfg.Database.Retention.Raw.Duration().Milliseconds()
	if r.FromMS < rawFrom || r.FromMS < cutoff {
		result.Limitation = "Only retained individual flows are included; periods outside raw retention may be incomplete or unavailable, even if older rows remain. Historical relationships cannot be reconstructed from aggregates."
	}
	if !available {
		result.Limitation = "Raw relationships are unavailable for this period because individual flows may have aged out of retention; historical relationships cannot be reconstructed from aggregates."
		return result, nil
	}
	// Stream the indexed range without a whole-range GROUP BY or sort. SQLite
	// retains one statement snapshot while Go keeps at most maxSankeyPairs
	// nonzero pairs. Never LIMIT raw rows: that would silently change rankings.
	// The API supplies a deadline for the potentially long range scan.
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return result, err
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, "BEGIN"); err != nil {
		return result, err
	}
	defer conn.ExecContext(context.Background(), "ROLLBACK")
	query := `SELECT ` + left + `, ` + right + `, ` + exporter + `, ` + measure + `
		FROM flows INDEXED BY idx_flows_end WHERE end_ms >= ? AND end_ms < ?`
	leftTotals, rightTotals := map[sankeyKey]uint64{}, map[sankeyKey]uint64{}
	pairs := map[sankeyPair]uint64{}
	var total uint64
	{
		rows, err := conn.QueryContext(ctx, query, from, r.ToMS)
		if err != nil {
			return result, fmt.Errorf("query sankey: %w", err)
		}
		first := true
		for rows.Next() {
			var l, r, exp string
			var value uint64
			if err := rows.Scan(&l, &r, &exp, &value); err != nil {
				rows.Close()
				return result, fmt.Errorf("scan sankey: %w", err)
			}
			if first {
				first = false
				if s.sankeyScanHook != nil {
					s.sankeyScanHook(ctx)
				}
			}
			if value == 0 {
				continue
			}
			lk, rk := sankeyKey{l, exp}, sankeyKey{r, exp}
			p := sankeyPair{lk, rk}
			if _, exists := pairs[p]; !exists && len(pairs) >= maxSankeyPairs {
				rows.Close()
				return result, ErrSankeyTooLarge
			}
			if math.MaxUint64-total < value {
				rows.Close()
				return result, errors.New("sankey metric overflow")
			}
			total += value
			if err := sankeyAdd(leftTotals, lk, value); err != nil {
				rows.Close()
				return result, err
			}
			if err := sankeyAdd(rightTotals, rk, value); err != nil {
				rows.Close()
				return result, err
			}
			pairs[p] += value // bounded by total, checked above
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return result, err
		}
		if err := ctx.Err(); err != nil {
			return result, err
		}
	}
	sides := [2]string{"source", "destination"}
	if dimension == "interface" {
		sides = [2]string{"ingress", "egress"}
	}
	if dimension == "vlan" {
		sides = [2]string{"input", "output"}
	}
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
		ids := make(map[sankeyKey]string, len(keys))
		var otherValue uint64
		otherID := sankeyID(side, sankeyKey{}, true)
		for i, k := range keys {
			if i >= 10 {
				ids[k] = otherID
				otherValue += totals[k]
				continue
			}
			id := sankeyID(side, k, false)
			ids[k] = id
			label := k.key
			if (dimension == "host" && k.key == "") || (dimension == "interface" && k.key == "0") || (dimension == "vlan" && k.key == "-1") {
				label = "Unknown"
			}
			result.Nodes = append(result.Nodes, SankeyNode{ID: id, Label: label, Side: side, Key: k.key, Exporter: k.exporter, Value: totals[k]})
		}
		if len(keys) > 10 {
			result.Nodes = append(result.Nodes, SankeyNode{ID: otherID, Label: "Other", Side: side, Other: true, Value: otherValue})
		}
		return ids
	}
	lids, rids := rank(leftTotals, sides[0]), rank(rightTotals, sides[1])
	type edge struct{ source, target string }
	links := map[edge]uint64{}
	for p, value := range pairs {
		e := edge{lids[p.source], rids[p.target]}
		if math.MaxUint64-links[e] < value {
			return result, errors.New("sankey metric overflow")
		}
		links[e] += value
	}
	for e, value := range links {
		result.Links = append(result.Links, SankeyLink{Source: e.source, Target: e.target, Value: value})
	}
	sort.Slice(result.Links, func(i, j int) bool {
		if result.Links[i].Source != result.Links[j].Source {
			return result.Links[i].Source < result.Links[j].Source
		}
		return result.Links[i].Target < result.Links[j].Target
	})
	return result, nil
}
