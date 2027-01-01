// bt-influxql executes InfluxQL locally over the dataset read API.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/influxdata/influxdb/models"
	"github.com/influxdata/influxdb/query"
	iq "github.com/influxdata/influxql"
)

const maxRows = 50000

var identifier = regexp.MustCompile("^[a-z0-9_]{1,64}$")

type result struct {
	Accepted    int
	seriesSizes []int
	Columns     []string
	Rows        [][]any
	Truncated   bool
	More        bool
}

var errNoMeasurement = errors.New("measurement missing")

type store struct {
	numericBuckets bool
	epochScale     int64
	selectors      []selector
	reductions     []selector
	projection     map[string]bool
	schema         map[string]mapping
	// The engine builds field iterators concurrently. Serialize cache fills and
	// reductions to share the HTTP byte budget and bound peak response memory.
	fetch     sync.Mutex
	db        string
	tags      map[string]bool
	native    snapshotQuery
	sql       func(string) (result, error)
	tables    map[string]*table
	remaining int
}
type table struct {
	selectList string
	cols       map[string]int
	fields     map[string]iq.DataType
	tags       map[string]struct{}
	tick       int64
	data       map[string][][]any
	raw        map[string]*result
}

var upstream = &http.Transport{MaxIdleConns: 4, MaxIdleConnsPerHost: 2, IdleConnTimeout: 30 * time.Second}

func remote(ctx context.Context, url, token string) func(string, any) (result, error) {
	client := http.Client{Transport: upstream, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	budget := int64(32 << 20)
	return func(path string, payload any) (out result, err error) {
		body, err := json.Marshal(payload)
		if err != nil {
			return out, err
		}
		if len(body) > 8<<20 {
			return out, fmt.Errorf("request over 8 MiB")
		}
		req, err := http.NewRequestWithContext(ctx, "POST", url+path, bytes.NewReader(body))
		if err != nil {
			return out, err
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+token)
		resp, err := client.Do(req)
		if err != nil {
			return out, err
		}
		defer resp.Body.Close()
		if resp.StatusCode != 200 {
			b, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
			if resp.StatusCode == 404 && path == "/sql" && strings.Contains(string(b), "404 dataset") {
				return out, errNoMeasurement
			}
			return out, fmt.Errorf("%s %s", resp.Status, b)
		}
		r := &io.LimitedReader{R: resp.Body, N: budget + 1}
		dec := json.NewDecoder(r)
		dec.UseNumber()
		err = dec.Decode(&out)
		budget = r.N - 1
		if budget < 0 || out.Truncated {
			return out, fmt.Errorf("response limit reached, narrow the time range")
		}
		return out, err
	}
}
func (s *store) logical(table, key string) string {
	for name, col := range s.schema[table].Fields {
		if col == key {
			return name
		}
	}
	return key
}
func (s *store) describe(name string) (*table, error) {
	if !identifier.MatchString(name) {
		return nil, fmt.Errorf("invalid table %q", name)
	}
	if t := s.tables[name]; t != nil {
		return t, nil
	}
	if len(s.tables) >= 64 {
		return nil, fmt.Errorf("too many measurements")
	}
	r, err := s.sql("DESCRIBE \"" + name + "\"")
	if errors.Is(err, errNoMeasurement) {
		t := &table{}
		s.tables[name] = t
		return t, nil
	}
	if err != nil {
		return nil, err
	}
	t := &table{"*", map[string]int{}, map[string]iq.DataType{}, map[string]struct{}{}, 0, map[string][][]any{}, map[string]*result{}}
	var cols []string
	for _, row := range r.Rows {
		if len(row) < 2 {
			return nil, fmt.Errorf("invalid schema")
		}
		k, typ := fmt.Sprint(row[0]), fmt.Sprint(row[1])
		physical := k
		k = s.logical(name, k)
		if len(r.Rows) > 8 && s.projection != nil && k != "time" && !s.projection[k] {
			continue
		}
		if !identifier.MatchString(physical) {
			return nil, fmt.Errorf("invalid column")
		}
		t.cols[k] = len(cols)
		cols = append(cols, fmt.Sprintf("%q", physical))
		switch typ {
		case "timestamp_s", "timestamp_ms", "timestamp_us", "timestamp_ns":
			t.tick = map[string]int64{"timestamp_s": 1e9, "timestamp_ms": 1e6, "timestamp_us": 1e3, "timestamp_ns": 1}[typ]
		case "text":
			if s.tags[k] || slices.Contains(s.schema[name].Tags, k) {
				t.tags[k] = struct{}{}
			} else {
				t.fields[k] = iq.String
			}
		case "boolean":
			t.fields[k] = iq.Boolean
		case "int16", "int32", "int64":
			t.fields[k] = iq.Integer
		case "uint32", "uint64":
			t.fields[k] = iq.Unsigned
		case "float32", "float64":
			t.fields[k] = iq.Float
		default:
			return nil, fmt.Errorf("unsupported type %s", typ)
		}
	}
	if len(cols) < len(r.Rows) {
		t.selectList = strings.Join(cols, ", ")
	}
	if t.tick == 0 {
		return nil, fmt.Errorf("missing time column")
	}
	s.tables[name] = t
	return t, nil
}
func (s *store) expand(src iq.Sources) (iq.Sources, error) {
	var out iq.Sources
	for _, v := range src {
		switch m := v.(type) {
		case *iq.SubQuery:
			var err error
			m.Statement.Sources, err = s.expand(m.Statement.Sources)
			if err != nil {
				return nil, err
			}
			out = append(out, m)
		case *iq.Measurement:
			if m.Database != "" && m.Database != s.db || m.RetentionPolicy != "" && m.RetentionPolicy != "autogen" {
				return nil, fmt.Errorf("only selected database and autogen supported")
			}
			if m.Regex != nil {
				r, err := s.sql("SHOW TABLES")
				if err != nil {
					return nil, err
				}
				for _, row := range r.Rows {
					n := fmt.Sprint(row[0])
					if m.Regex.Val.MatchString(n) {
						out = append(out, &iq.Measurement{Name: n})
					}
				}
			} else {
				out = append(out, m)
			}
		}
	}
	return out, nil
}
func (s *store) MapShards(src iq.Sources, _ iq.TimeRange, _ query.SelectOptions) (query.ShardGroup, error) {
	for _, v := range src {
		switch m := v.(type) {
		case *iq.SubQuery:
			if _, err := s.MapShards(m.Statement.Sources, iq.TimeRange{}, query.SelectOptions{}); err != nil {
				return nil, err
			}
		case *iq.Measurement:
			if _, err := s.describe(m.Name); err != nil {
				return nil, err
			}
		}
	}
	return s, nil
}
func (s *store) Close() error { return nil }
func (s *store) FieldDimensions(m *iq.Measurement) (map[string]iq.DataType, map[string]struct{}, error) {
	t, err := s.describe(m.Name)
	if err != nil {
		return nil, nil, err
	}
	return t.fields, t.tags, nil
}
func (s *store) MapType(m *iq.Measurement, k string) iq.DataType {
	t := s.tables[m.Name]
	if t == nil {
		return iq.Unknown
	}
	if _, ok := t.tags[k]; ok {
		return iq.Tag
	}
	return t.fields[k]
}
func (s *store) IteratorCost(*iq.Measurement, query.IteratorOptions) (query.IteratorCost, error) {
	return query.IteratorCost{}, nil
}
func (t *table) bounds(start, end int64) (int64, int64) {
	lo := max(start, 0) / t.tick
	if lo*t.tick < start {
		lo++
	}
	hi := end / t.tick
	return lo, hi
}
func (s *store) read(name string, t *table, start, end int64, opt *query.IteratorOptions) (*result, error) {
	s.fetch.Lock()
	defer s.fetch.Unlock()
	lo, hi := t.bounds(start, end)
	if end < 0 || lo > hi {
		return &result{}, nil
	}
	where := fmt.Sprintf(" WHERE time >= %d AND time <= %d", lo, hi)
	order := ""
	limit := 0
	// Only raw auxiliary-field reads can discard history. Null-only records
	// are omitted by InfluxQL before LIMIT, so push that test down too.
	if opt != nil && opt.Expr == nil && opt.Condition == nil && len(opt.GetDimensions()) == 0 && !opt.Dedupe && opt.SOffset == 0 && opt.Limit > 0 && opt.Limit <= maxRows && opt.Offset <= maxRows-opt.Limit {
		var fields []string
		for _, a := range opt.Aux {
			if _, ok := t.fields[a.Val]; ok {
				if !identifier.MatchString(a.Val) {
					fields = nil
					break
				}
				fields = append(fields, fmt.Sprintf("%q IS NOT NULL", a.Val))
			}
		}
		if len(fields) > 0 && len(fields) <= 30 {
			where += " AND (" + strings.Join(fields, " OR ") + ")"
			limit = opt.Limit + opt.Offset
			if !opt.Ascending {
				order = " DESC"
			}
		}
	}
	key := fmt.Sprintf("SELECT %s FROM %q%s ORDER BY time%s LIMIT ", t.selectList, name, where, order)
	cache := key + strconv.Itoa(limit)
	var dims []uint32
	if s.native != nil && opt != nil {
		for _, k := range opt.GetDimensions() {
			if i, ok := t.cols[k]; ok {
				dims = append(dims, uint32(i))
			}
		}
		// GroupBy is a map. Field iterators must share the same raw batch
		// even when the dimensions arrive in a different order.
		slices.Sort(dims)
		cache += fmt.Sprint(dims)
	}
	if rows, ok := t.raw[cache]; ok {
		return rows, nil
	}
	if limit == 0 {
		limit = s.remaining + 1
	}
	stmt := key + strconv.Itoa(limit)
	var r result
	var err error
	if s.native != nil {
		r, err = s.native(stmt, dims, true)
	} else {
		r, err = s.sql(stmt)
	}
	if err != nil {
		return nil, err
	}
	s.remaining -= len(r.Rows)
	if s.remaining < 0 {
		return nil, fmt.Errorf("input exceeds %d rows, narrow the time range", maxRows)
	}
	if len(t.cols) != len(r.Columns) {
		return nil, fmt.Errorf("schema changed")
	}
	for i, k := range r.Columns {
		k = s.logical(name, k)
		if idx, ok := t.cols[k]; !ok || idx != i {
			return nil, fmt.Errorf("schema changed")
		}
		for _, row := range r.Rows {
			if len(row) != len(r.Columns) {
				return nil, fmt.Errorf("invalid row")
			}
			if s.native != nil {
				if n, ok := row[i].(int64); ok {
					switch {
					case i == 0:
						row[i] = n * t.tick
					case t.fields[k] == iq.Unsigned:
						row[i] = uint64(n)
					case t.fields[k] == iq.Float:
						row[i] = float64(n)
					}
				}
			} else if n, ok := row[i].(json.Number); ok {
				switch t.fields[k] {
				case iq.Unsigned:
					row[i], err = strconv.ParseUint(n.String(), 10, 64)
				case iq.Float:
					row[i], err = n.Float64()
				default:
					row[i], err = n.Int64()
				}
				if err != nil {
					return nil, err
				}
				if i == 0 {
					row[i] = row[i].(int64) * t.tick
				}
			}
		}
	}
	if order != "" {
		slices.Reverse(r.Rows)
	}
	t.raw[cache] = &r
	return &r, nil
}

func (s *store) execute(ctx context.Context, st iq.Statement) ([]*models.Row, error) {
	s.tables = map[string]*table{}
	s.projection = nil
	stmt, ok := st.(*iq.SelectStatement)
	if !ok {
		return s.catalog(st)
	}
	if stmt.Target != nil {
		return nil, fmt.Errorf("expected read-only SELECT")
	}
	// Include predicate, auxiliary and grouping columns in the projection.
	fields := map[string]bool{}
	all := false
	iq.WalkFunc(stmt, func(n iq.Node) {
		switch v := n.(type) {
		case *iq.VarRef:
			fields[v.Val] = true
		case *iq.Wildcard, *iq.SubQuery:
			all = true
		}
	})
	iq.WalkFunc(stmt.Fields, func(n iq.Node) {
		if _, ok := n.(*iq.RegexLiteral); ok {
			all = true
		}
	})
	if !all {
		s.projection = fields
	}
	var err error
	stmt.Sources, err = s.expand(stmt.Sources)
	if err != nil || len(stmt.Sources) == 0 {
		return nil, err
	}
	s.selectors = selectorList(stmt, "first", "last")
	s.reductions = selectorList(stmt, "count", "sum", "mean")
	prepared, err := query.Prepare(stmt, s, query.SelectOptions{MaxSeriesN: 10000, MaxBucketsN: maxRows})
	if err != nil {
		return nil, err
	}
	defer prepared.Close()
	if rows, handled, err := s.directBuckets(ctx, stmt); handled {
		return rows, err
	}
	cur, err := prepared.Select(ctx)
	if err != nil {
		return nil, err
	}
	e := query.NewEmitter(cur, 1024)
	defer e.Close()
	var series []*models.Row
	count, cells := 0, 0
	for {
		row, more, err := e.Emit()
		if err != nil {
			return nil, err
		}
		if row != nil {
			count += len(row.Values)
			cells += len(row.Values) * len(row.Columns)
			if count > maxRows || cells > 500000 {
				return nil, fmt.Errorf("output too large")
			}
			if n := len(series); n > 0 && series[n-1].Partial {
				prev := series[n-1]
				prev.Values = append(prev.Values, row.Values...)
				prev.Partial = row.Partial
			} else {
				series = append(series, row)
			}
		}
		if !more {
			return series, nil
		}
	}
}
func main() {
	if len(os.Args) > 1 && os.Args[1] == "copy" {
		if err := copyCommand(os.Args[2:]); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				return
			}
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}
	flag.Usage = func() {
		fmt.Fprintln(flag.CommandLine.Output(), "bt-influxql copy -from URL -db DATABASE [-dry-run] (see copy -help)")
		fmt.Fprintln(flag.CommandLine.Output(), "bt-influxql -db DATABASE [options] [QUERY]")
		flag.PrintDefaults()
	}
	url := flag.String("url", os.Getenv("BT_DB_URL"), "BreakTest DB HTTP endpoint")
	db := flag.String("db", "", "dataset name")
	tags := flag.String("tags", "", "comma-separated text columns used as tags")
	into := flag.String("into", "", "allow writes only to this SQL-created target table")
	addr := flag.String("listen", "", "serve read-only /query on loopback address:port")
	path := flag.String("schema", "", "per-table tag and field mapping for HTTP mode")
	local := flag.String("local", "", "read an immutable local store snapshot (native gateway build only)")
	flag.Parse()
	if *local != "" && *addr == "" {
		flag.Usage()
		os.Exit(2)
	}
	if *url == "" {
		*url = "http://127.0.0.1:8099"
	}
	if *addr == "" && (flag.NArg() != 1 || *path != "") || *addr != "" && (flag.NArg() != 0 || *into != "") || !identifier.MatchString(*db) {
		flag.Usage()
		os.Exit(2)
	}
	token := os.Getenv("BREAKTEST_DB_DATASET_READ_TOKEN")
	if token == "" {
		token = os.Getenv("BREAKTEST_DB_ADMIN_TOKEN")
	}
	base := strings.TrimRight(*url, "/") + "/datasets/" + *db
	var err error
	if *addr != "" {
		err = listen(*db, base, token, *tags, *addr, *path, *local)
	} else {
		err = command(base, *db, *tags, token, *into, flag.Arg(0))
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
