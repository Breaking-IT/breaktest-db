package main

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"math/rand"
	"net/http"
	"os"
	"slices"
	"time"

	d "github.com/timescale/tsbs/cmd/tsbs_generate_queries/uses/devops"
	"github.com/timescale/tsbs/pkg/data"
	sim "github.com/timescale/tsbs/pkg/data/usecases/devops"
	"github.com/timescale/tsbs/pkg/targets/influx"
)

var (
	stages        = flag.Bool("stages", false, "report time in HTTP calls and response bytes per timed query")
	httpElapsed   time.Duration
	responseBytes int
	routes        = flag.Bool("routes", false, "print PR 36 bucket route and exit")
	mode          = flag.String("mode", "native", "native or influxql")
	calls         int
	baseURL       = flag.String("url", "http://127.0.0.1:8099", "BreakTest DB base URL")
	scale         = flag.Int("scale", 100, "hosts (8 to 10000)")
	repeats       = flag.Int("queries", 5, "timed queries per family")
	seed          = flag.Int64("seed", 123, "TSBS random seed")
	rollups       = flag.Bool("rollups", false, "maintain minute and hourly summaries")
	start         = time.Date(2016, 1, 1, 0, 0, 0, 0, time.UTC)
	end           = start.Add(24 * time.Hour)
	client        = http.Client{Timeout: 5 * time.Minute}
)

const step = 10 * time.Second

type object = map[string]any

func check(e error) {
	if e != nil {
		panic(e)
	}
}
func encode(v any) []byte { b, e := json.Marshal(v); check(e); return b }
func report(v any)        { fmt.Println(string(encode(v))) }

func post(path string, b []byte) []byte {
	calls++
	var before time.Time
	if *stages {
		before = time.Now()
	}
	token, kind := "BREAKTEST_DB_ADMIN_TOKEN", "application/json"
	if path == "write" {
		path = "/write?db=tsbs"
		token, kind = "BREAKTEST_DB_INFLUX_TOKEN", "text/plain"
	} else if path == "influxql" {
		path = "/query"
		token, kind = "BREAKTEST_DB_DATASET_READ_TOKEN", "application/x-www-form-urlencoded"
	} else {
		if path == "query" || path == "aggregate" {
			token = "BREAKTEST_DB_DATASET_READ_TOKEN"
		}
		path = "/datasets/tsbs/" + path
	}
	req, e := http.NewRequest("POST", *baseURL+path, bytes.NewReader(b))
	check(e)
	if *peer == "" {
		req.Header.Set("Authorization", "Bearer "+os.Getenv(token))
	}
	req.Header.Set("Content-Type", kind)
	resp, e := client.Do(req)
	check(e)
	defer resp.Body.Close()
	out, e := io.ReadAll(resp.Body)
	check(e)
	if resp.StatusCode/100 != 2 {
		panic(fmt.Sprintf("%s %s: %s", path, resp.Status, out))
	}
	if *stages {
		httpElapsed += time.Since(before)
		responseBytes += len(out)
	}
	return out
}

func generate(f *os.File) *reference {
	rand.Seed(*seed)
	cfg := sim.CPUOnlySimulatorConfig{HostCount: uint64(*scale), InitHostCount: uint64(*scale), HostConstructor: sim.NewHostCPUOnly, Start: start, End: end}
	s := cfg.NewSimulator(step, 0)
	fingerprint := sha256.New()
	w := bufio.NewWriterSize(io.MultiWriter(f, fingerprint), 1<<20)
	p := data.NewPoint()
	ser := influx.Serializer{}
	ref := &reference{tags: make([][]any, *scale), values: make([][10]byte, 0, *scale*8640)}
	for !s.Finished() {
		p.Reset()
		if !s.Next(p) {
			continue
		}
		check(ser.Serialize(p, w))
		ref.add(p)
	}
	check(w.Flush())
	if *makeFixture == "" {
		_, e := f.Seek(0, 0)
		check(e)
	}
	ref.fingerprint = fmt.Sprintf("%x", fingerprint.Sum(nil))
	if len(ref.values) != *scale*8640 {
		panic("unexpected simulator size")
	}
	report(object{"fixture_sha256": fmt.Sprintf("%x", fingerprint.Sum(nil))})
	return ref
}

func load(f *os.File, ref *reference) {
	cols := [][]any{{"time", "timestamp_ns", false}}
	for _, key := range sim.MachineTagKeys {
		cols = append(cols, []any{string(key), "text", false})
	}
	for _, key := range d.GetAllCPUMetrics() {
		cols = append(cols, []any{key, "int64", false})
	}
	cols = append(cols, []any{"measurement", "text", false})
	profile := object{"version": 1, "lifecycle": "continuous", "tables": object{"cpu": cols}, "settings": object{"flush_ms": 60000, "flush_rows": 50000, "flush_bytes": 33554432, "durable_writes": true}}
	if *rollups {
		profile["grouped_rollups"] = object{"cpu": object{"dimensions": []string{"hostname"}, "fields": d.GetAllCPUMetrics(), "intervals": []int64{int64(time.Minute), int64(time.Hour)}}}
	}
	post("create", encode(profile))
	scanner := bufio.NewScanner(f)
	var batch bytes.Buffer
	n := 0
	t := time.Now()
	for scanner.Scan() {
		batch.Write(scanner.Bytes())
		batch.WriteByte('\n')
		n++
		if n%*loadBatch == 0 {
			post("write", batch.Bytes())
			batch.Reset()
		}
	}
	check(scanner.Err())
	if batch.Len() > 0 {
		post("write", batch.Bytes())
	}
	ack := time.Since(t).Seconds()
	post("flush", []byte("{}"))
	total := time.Since(t).Seconds()
	count := request{Table: "cpu", Start: start.UnixNano(), End: end.UnixNano(), Interval: int64(24 * time.Hour), Aggregates: [][2]string{{"count", "*"}}}
	rows := execute(count)
	if len(rows) != 1 || rows[0][1].(json.Number).String() != fmt.Sprint(len(ref.values)) {
		panic("loaded count mismatch")
	}
	report(object{"mode": *mode, "hosts": *scale, "seed": *seed, "rollups": *rollups, "rows": n, "ack_s": ack, "flush_inclusive_s": total, "rows_s": float64(n) / ack, "metrics_s": 10 * float64(n) / ack})
}

type row = []any

func execute(r request) []row {
	if r.Order == "desc" {
		n := r.Limit
		r.Limit = 0
		r.Order = ""
		rows := execute(r)
		slices.Reverse(rows)
		return rows[:min(n, len(rows))]
	}
	path := "aggregate"
	if r.Interval == 0 {
		path = "query"
	}
	// Keep whole grouped buckets together. Raw windows are half-open and
	// bounded even if every sample passes the threshold.
	width := r.End - r.Start
	if len(r.Group) > 0 {
		buckets := min(100000 / *scale, 500000/(*scale*(len(r.Aggregates)+1)))
		width = int64(buckets) * r.Interval
	} else if path == "query" && len(r.Latest) == 0 && len(r.Filters) == 1 {
		width = int64(100000 / *scale) * int64(step)
	}
	var rows []row
	end := r.End
	for r.Start < end {
		r.End = min(end, r.Start+width)
		if r.End < end && r.Interval > 0 {
			r.End -= r.End % r.Interval
		}
		if path == "query" {
			r.Columns = cpuColumns()
			if len(r.Latest) == 0 {
				r.Format = "dictionary"
				rows = append(rows, decodeColumns(post(path, encode(r)), r.Columns)...)
				r.Start = r.End
				continue
			}
		}
		var result struct{ Rows []row }
		dec := json.NewDecoder(bytes.NewReader(post(path, encode(r))))
		dec.UseNumber()
		check(dec.Decode(&result))
		rows = append(rows, result.Rows...)
		r.Start = r.End
	}
	return rows
}

var both = flag.Bool("both", false, "measure InfluxQL reads on the same immutable native store")
var compareBounds = flag.Bool("compare-bounds", false, "pair InfluxDB 3 cast and timestamp bounds on short result sets")
var paged = flag.Bool("paged", false, "verify large threshold results one page at a time")
var familyOnly = flag.String("family", "", "restrict a repeat read to one family")
var readOnly = flag.Bool("read-only", false, "query an already loaded disposable fixture")
var loadBatch = flag.Int("batch", 5000, "rows per ingestion request")

func timed(ref *reference, name string, r request) float64 {
	// Limit client memory without charging verification to the server.
	width := r.End - r.Start
	if *paged && name == "high-cpu-all" {
		width = min(width, int64(500000 / *scale)*int64(step))
	}
	end := r.End
	var elapsed time.Duration
	for r.Start < end {
		r.End = min(end, r.Start+width)
		t := time.Now()
		var rows []row
		if *peer != "" {
			rows = peerRead(r)
		} else if *mode == "influxql" {
			rows = influxQuery(r)
		} else {
			rows = execute(r)
		}
		elapsed += time.Since(t)
		ref.verify(name, r, rows)
		r.Start = r.End
	}
	return elapsed.Seconds() * 1000
}

func run(ref *reference) {
	runQueries(ref)
	if *both && *peer == "" {
		*mode = "influxql"
		runQueries(ref)
	}
}

func runQueries(ref *reference) {
	core, e := d.NewCore(start, end, *scale)
	check(e)
	g := generator{core}
	for _, family := range suite {
		if *compareBounds {
			if *peer != "influx3" {
				panic("compare-bounds requires influx3")
			}
			switch family.name {
			case "single-groupby-1-1-1", "single-groupby-1-1-12", "cpu-max-all-1":
				pairBounds(ref, g, family)
			}
			continue
		}
		if *familyOnly != "" && *familyOnly != family.name {
			continue
		}
		func() {
			if *paged {
				defer func() {
					if err := recover(); err != nil {
						message := fmt.Sprint(err)
						report(object{"mode": *mode, "query": family.name, "verified": false, "error": message[:min(len(message), 300)]})
					}
				}()
			}
			runFamily(ref, g, family)
		}()
	}
}

func runFamily(ref *reference, g generator, family family) {
	rand.Seed(*seed)
	filler := family.make(g)
	fingerprint := sha256.New()
	var ms []float64
	var warmup float64
	var requests int
	var httpMS []float64
	var sizes []int
	for i := 0; i <= *repeats; i++ {
		q := filler.Fill(g.GenerateEmptyQuery()).(*cpuQuery)
		fingerprint.Write(encode(q.request))
		calls = 0
		httpElapsed, responseBytes = 0, 0
		elapsed := timed(ref, family.name, q.request)
		if i == 0 {
			warmup = elapsed
		} else {
			requests += calls
			if *stages {
				httpMS = append(httpMS, httpElapsed.Seconds()*1000)
				sizes = append(sizes, responseBytes)
			}
			ms = append(ms, elapsed)
		}
		q.Release()
	}
	slices.Sort(ms)
	pct := func(p float64) float64 { return ms[int(math.Ceil(p*float64(len(ms))))-1] }
	result := object{"query": family.name, "timed_http_calls": requests, "warmup_ms": warmup, "requests_sha256": fmt.Sprintf("%x", fingerprint.Sum(nil)), "verified": true, "samples_ms": ms, "p50_ms": pct(.50), "p95_ms": pct(.95), "p99_ms": pct(.99)}
	if *stages {
		// samples_ms is sorted. Keep these arrays in original request order.
		result["http_ms"] = httpMS
		result["response_bytes"] = sizes
	}
	if *paged {
		result["mode"] = *mode
	}
	report(result)
}
func main() {
	flag.Parse()
	if *routes {
		report(route())
		return
	}
	if *makeFixture != "" && *scale >= 8 && *scale <= 10000 {
		saveFixture(*makeFixture)
		return
	}
	if *loadBatch <= 0 || *loadBatch > 50000 {
		log.Fatal("invalid batch size")
	}
	if *mode != "native" && *mode != "influxql" {
		log.Fatal("unknown mode")
	}
	if !*paged && *mode == "influxql" && *scale > 1000 {
		log.Fatal("InfluxQL supports up to 1000 hosts within the snapshot validation budget")
	}
	if *scale < 8 || *scale > 10000 || *repeats < 1 || *peer == "" && (os.Getenv("BREAKTEST_DB_ADMIN_TOKEN") == "" || os.Getenv("BREAKTEST_DB_INFLUX_TOKEN") == "" || os.Getenv("BREAKTEST_DB_DATASET_READ_TOKEN") == "") {
		log.Fatal("require 8..10000 hosts, positive query count and admin, reader and influx tokens")
	}
	if *fixture != "" {
		useFixture(*fixture)
		return
	}
	f, e := os.CreateTemp("", "tsbs-*.lp")
	check(e)
	defer os.Remove(f.Name())
	defer f.Close()
	ref := generate(f)
	if *peer != "" {
		peerLoad(f, ref)
	} else {
		load(f, ref)
	}
	run(ref)
}

// Alternate which form sees each request first. Both must match the reference.
func pairBounds(ref *reference, g generator, family family) {
	defer func() { castTimeBounds = false }()
	rand.Seed(*seed)
	filler := family.make(g)
	fingerprint := sha256.New()
	samples := map[bool][]float64{}
	for i := 0; i <= *repeats; i++ {
		q := filler.Fill(g.GenerateEmptyQuery()).(*cpuQuery)
		fingerprint.Write(encode(q.request))
		for j := 0; j < 2; j++ {
			castTimeBounds = (i+j)%2 == 0
			elapsed := timed(ref, family.name, q.request)
			if i > 0 {
				samples[castTimeBounds] = append(samples[castTimeBounds], elapsed)
			}
		}
		q.Release()
	}
	report(object{"query": family.name, "cast_ms": samples[true], "timestamp_ms": samples[false], "requests_sha256": fmt.Sprintf("%x", fingerprint.Sum(nil)), "verified": true})
}
