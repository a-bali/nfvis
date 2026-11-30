package store

import (
	"context"
	"database/sql"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/a-bali/nfvis/internal/config"
)

// Set SANKEY_BENCH_DB to an isolated SQLite extract; it is opened read-only.
func BenchmarkSankeyExtract(b *testing.B) {
	name := os.Getenv("SANKEY_BENCH_DB")
	if name == "" {
		b.Skip("set SANKEY_BENCH_DB")
	}
	u := url.URL{Scheme: "file", Path: name}
	q := u.Query()
	q.Set("mode", "ro")
	q.Add("_pragma", "temp_store(MEMORY)")
	u.RawQuery = q.Encode()
	db, err := sql.Open("sqlite", u.String())
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	cfg := config.Default()
	cfg.Database.Retention.Raw = config.Duration(10 * 365 * 24 * time.Hour)
	st := &Store{db: db, cfg: cfg}
	from, _ := time.Parse(time.RFC3339, "2026-11-30T08:11:43Z")
	to, _ := time.Parse(time.RFC3339, "2026-11-30T11:11:44Z")
	r := Range{from.UnixMilli(), to.UnixMilli()}
	for _, dim := range []string{"host", "interface"} {
		b.Run(dim, func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
				_, err := st.Sankey(ctx, r, dim, "bytes")
				cancel()
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
