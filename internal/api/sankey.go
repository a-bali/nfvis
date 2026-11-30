package api

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/a-bali/nfvis/internal/store"
)

const sankeyTimeout = 15 * time.Second

func (a *Server) sankey(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), sankeyTimeout)
	defer cancel()
	tr, err := a.parseRange(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", err.Error())
		return
	}
	dimension, metric := r.URL.Query().Get("dimension"), r.URL.Query().Get("metric")
	if dimension != "host" && dimension != "interface" && dimension != "vlan" {
		writeError(w, http.StatusBadRequest, "bad_request", "dimension must be host, interface, or vlan")
		return
	}
	if metric != "bytes" && metric != "packets" && metric != "flows" {
		writeError(w, http.StatusBadRequest, "bad_request", "metric must be bytes, packets, or flows")
		return
	}
	release, err := a.store.AcquireSankey(ctx)
	if err != nil {
		a.sankeyError(w, ctx, err)
		return
	}
	result, err := func() (store.SankeyResult, error) {
		// Release even on panic, but never hold a query permit while writing to a
		// potentially slow or disconnected client.
		defer release()
		result, err := a.store.Sankey(ctx, tr, dimension, metric)
		if err == nil && dimension == "host" {
			err = a.labelSankeyHosts(ctx, tr, &result)
		}
		return result, err
	}()
	if err != nil {
		a.sankeyError(w, ctx, err)
		return
	}
	if err := ctx.Err(); err != nil {
		a.sankeyError(w, ctx, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

func (a *Server) sankeyError(w http.ResponseWriter, ctx context.Context, err error) {
	switch {
	case errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded):
		writeError(w, http.StatusServiceUnavailable, "query_timeout", "Sankey query timed out; select a narrower time range.")
	case errors.Is(err, context.Canceled) || errors.Is(ctx.Err(), context.Canceled):
		writeError(w, http.StatusRequestTimeout, "query_canceled", "Sankey request canceled.")
	case errors.Is(err, store.ErrSankeyOverloaded):
		w.Header().Set("Retry-After", "1")
		writeError(w, http.StatusServiceUnavailable, "query_overloaded", "Too many Sankey requests; retry later.")
	case errors.Is(err, store.ErrSankeyTooLarge):
		writeError(w, http.StatusUnprocessableEntity, "query_too_large", "Sankey exceeds the 10000 distinct pair limit; select a narrower time range.")
	default:
		a.log.Error("sankey query failed", "error", err)
		writeError(w, http.StatusInternalServerError, "database", "sankey query failed")
	}
}

// Resolve only displayed, identifiable hosts, preserving IP keys and fallback
// labels. Source and destination histories are independent, as on /top.
func (a *Server) labelSankeyHosts(ctx context.Context, tr store.Range, result *store.SankeyResult) error {
	for _, side := range []string{"source", "destination"} {
		var hosts []string
		for _, node := range result.Nodes {
			if node.Side == side && !node.Other && node.Key != "" {
				hosts = append(hosts, node.Key)
			}
		}
		names, err := a.store.LatestHistoricalNames(ctx, tr, side, hosts)
		if err != nil {
			return err
		}
		for i := range result.Nodes {
			node := &result.Nodes[i]
			if node.Side == side && !node.Other && node.Key != "" && names[node.Key] != "" {
				node.Label = names[node.Key]
			}
		}
	}
	return nil
}
