package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/influxdata/influxdb/models"
	iq "github.com/influxdata/influxql"
)

// One loopback endpoint per dataset. Never forward Grafana credentials or
// accept a caller-controlled database, target table or upstream URL.
type mapping struct {
	Tags   []string          `json:"tags"`
	Fields map[string]string `json:"fields"`
}
type snapshotQuery func(string, []uint32, bool) (result, error)
type gateway struct {
	local           bool
	db, base, token string
	tags            map[string]bool
	schema          map[string]mapping
	slots           chan struct{}
}
type response struct {
	ID     int           `json:"statement_id"`
	Series []*models.Row `json:"series,omitempty"`
	Error  string        `json:"error,omitempty"`
}

func (g *gateway) serve(addr, path string) error {
	host, _, err := net.SplitHostPort(addr)
	if err != nil || !net.ParseIP(host).IsLoopback() {
		return fmt.Errorf("listen address must be loopback")
	}
	if path != "" {
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if err = json.Unmarshal(data, &g.schema); err != nil {
			return err
		}
	}
	server := http.Server{Addr: addr, Handler: g, ReadTimeout: 10 * time.Second, WriteTimeout: 40 * time.Second, IdleTimeout: 60 * time.Second, MaxHeaderBytes: 16384}
	return server.ListenAndServe()
}
func (g *gateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Influxdb-Version", "1.8.10")
	fail := func(code int, msg string) {
		w.WriteHeader(code)
		json.NewEncoder(w).Encode(map[string]string{"error": msg})
	}
	if r.URL.Path == "/ping" && (r.Method == "HEAD" || r.Method == "GET") {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if r.URL.Path != "/query" {
		fail(404, "expected /query")
		return
	}
	if r.Method != "POST" && r.Method != "GET" {
		fail(405, "expected GET or POST")
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, 128<<10)
	if err := r.ParseForm(); err != nil {
		fail(400, "invalid form")
		return
	}
	if db := r.Form.Get("db"); db != "" && db != g.db {
		fail(403, "database mismatch")
		return
	}
	if rp := r.Form.Get("rp"); rp != "" && rp != "autogen" {
		fail(400, "unsupported retention policy")
		return
	}
	epoch := r.Form.Get("epoch")
	scale, ok := map[string]int64{"": 0, "ns": 1, "u": 1000, "µ": 1000, "ms": 1e6, "s": 1e9, "m": 60e9, "h": 3600e9}[epoch]
	if !ok {
		fail(400, "invalid epoch")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()
	select {
	case g.slots <- struct{}{}:
		defer func() { <-g.slots }()
	case <-ctx.Done():
		fail(429, "busy")
		return
	}
	text := r.Form.Get("q")
	if len(text) > 65536 {
		fail(400, "statement too large")
		return
	}
	parsed, err := iq.ParseQuery(text)
	if err != nil {
		fail(400, err.Error())
		return
	}
	if len(parsed.Statements) == 0 || len(parsed.Statements) > 16 {
		fail(400, "expected 1 to 16 statements")
		return
	}

	s := store{epochScale: scale, db: g.db, tags: g.tags, schema: g.schema, remaining: maxRows}
	if g.local {
		s.native = snapshot(ctx, g.db)
		s.sql = func(sql string) (result, error) { return s.native(sql, nil, false) }
	} else {
		post := remote(ctx, g.base, g.token)
		s.sql = func(sql string) (result, error) { return post("/sql", map[string]string{"sql": sql}) }
	}
	results := []response{}
	cells := 0
	for i, stmt := range parsed.Statements {
		if _, write := stmt.(*iq.CreateContinuousQueryStatement); write {
			fail(403, "read only")
			return
		}
		if sel, ok := stmt.(*iq.SelectStatement); ok {
			if sel.Target != nil {
				fail(403, "read only")
				return
			}
			if err := validate(sel); err != nil {
				fail(400, err.Error())
				return
			}
		}
		rows, err := s.execute(ctx, stmt)
		if err != nil {
			results = append(results, response{ID: i, Error: err.Error()})
			break
		}
		// The direct plan already checked all output bounds and applied
		// the epoch. Only stream once the whole request has succeeded.
		if len(parsed.Statements) == 1 && s.numericBuckets && len(rows) > 0 {
			writeBuckets(w, rows)
			return
		}
		for _, row := range rows {
			cells += len(row.Values) * len(row.Columns)
			if cells > 500000 {
				fail(400, "output too large")
				return
			}
			if scale != 0 {
				for _, v := range row.Values {
					if stamp, ok := v[0].(time.Time); ok {
						v[0] = stamp.UnixNano() / scale
					}
				}
			}
		}
		results = append(results, response{ID: i, Series: rows})
	}
	json.NewEncoder(w).Encode(map[string]any{"results": results})
}
func listen(db, base, token, tags, addr, path, local string) error {
	g := gateway{db: db, base: base, token: token, tags: map[string]bool{}, slots: make(chan struct{}, 2)}
	for _, k := range strings.Split(tags, ",") {
		g.tags[strings.TrimSpace(k)] = true
	}
	if local != "" {
		if err := openSnapshot(local); err != nil {
			return err
		}
		g.local = true
	}
	return g.serve(addr, path)
}
