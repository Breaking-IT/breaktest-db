// Peer adapters for the same simulator, query stream and result verifier.
// Use only against an empty disposable server. No schema is dropped or replaced.
package main

import (
	"bufio"
	"bytes"
	"database/sql"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/lib/pq"
)

var castTimeBounds bool
var argMax = flag.Bool("arg-max", false, "use grouped ClickHouse argMax for lastpoint")
var peer = flag.String("peer", "", "fresh local peer: influx1, influx3, timescale, clickhouse, questdb")
var pg *sql.DB

func send(path string, body []byte, kind string) []byte {
	var resp *http.Response
	var err error
	if body == nil {
		resp, err = client.Get(*baseURL + path)
	} else {
		resp, err = client.Post(*baseURL+path, kind, bytes.NewReader(body))
	}
	check(err)
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	check(err)
	if resp.StatusCode/100 != 2 {
		panic(fmt.Sprintf("%s %s", resp.Status, data[:min(len(data), 500)]))
	}
	return data
}

func peerSQL(q string, names []string) []row {
	calls++
	var rows []row
	switch *peer {
	case "timescale":
		result, err := pg.Query(q)
		check(err)
		defer result.Close()
		vals := make([]any, len(names))
		ptrs := make([]any, len(vals))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		for result.Next() {
			check(result.Scan(ptrs...))
			r := make(row, len(vals))
			for i, x := range vals {
				switch v := x.(type) {
				case string:
					r[i] = v
				case []byte:
					r[i] = json.Number(string(v))
				default:
					r[i] = json.Number(fmt.Sprint(v))
				}
			}
			rows = append(rows, r)
		}
		check(result.Err())
	case "clickhouse":
		data := send("/?output_format_json_quote_64bit_integers=0", []byte(q+" FORMAT JSONCompactEachRow"), "text/plain")
		dec := json.NewDecoder(bytes.NewReader(data))
		dec.UseNumber()
		for dec.More() {
			var r row
			check(dec.Decode(&r))
			rows = append(rows, r)
		}
	case "questdb":
		data := send("/exec?query="+url.QueryEscape(q), nil, "")
		var res struct {
			Dataset []row
			Error   string
		}
		dec := json.NewDecoder(bytes.NewReader(data))
		dec.UseNumber()
		check(dec.Decode(&res))
		if res.Error != "" {
			panic(res.Error)
		}
		rows = res.Dataset
	case "influx3":
		data := send("/api/v3/query_sql", encode(object{"db": "tsbs", "q": q, "format": "json"}), "application/json")
		var res []object
		dec := json.NewDecoder(bytes.NewReader(data))
		dec.UseNumber()
		check(dec.Decode(&res))
		for _, m := range res {
			r := make(row, len(names))
			for i, k := range names {
				r[i] = m[k]
			}
			rows = append(rows, r)
		}
	}
	return rows
}

func peerRead(r request) []row {
	if *peer == "influx1" {
		return influxQuery(r)
	}
	tick := "ts"
	if *peer == "questdb" {
		tick = "(cast(timestamp as long)*1000)"
	}
	if *peer == "influx3" {
		tick = "cast(time as bigint)"
	}
	where := fmt.Sprintf(" WHERE %s >= %d AND %s < %d", tick, r.Start, tick, r.End)
	if *peer == "influx3" && !castTimeBounds {
		where = fmt.Sprintf(" WHERE time >= to_timestamp_nanos(%d) AND time < to_timestamp_nanos(%d)", r.Start, r.End)
	}
	if *peer == "questdb" {
		where = fmt.Sprintf(" WHERE timestamp >= %d AND timestamp < %d", (r.Start+999)/1000, (r.End+999)/1000)
	}
	for _, f := range r.Filters {
		switch f[1] {
		case "eq":
			where += " AND hostname='" + f[2].(string) + "'"
		case "in":
			where += " AND hostname IN ('" + strings.Join(f[2].([]string), "','") + "')"
		case "gt":
			where += " AND usage_user>90"
		default:
			panic("unsupported filter")
		}
	}
	if r.Interval == 0 {
		names := cpuColumns()
		names[0] = "stamp"
		fields := tick + " AS stamp," + strings.Join(names[1:], ",")
		q := "SELECT " + fields + " FROM cpu" + where
		if len(r.Latest) > 0 {
			switch *peer {
			case "questdb":
				q += " LATEST ON timestamp PARTITION BY hostname"
			case "timescale":
				q = "SELECT DISTINCT ON (hostname) " + fields + " FROM cpu" + where + " ORDER BY hostname,ts DESC"
			case "clickhouse":
				if *argMax {
					projection := []string{"max(ts) AS stamp", "hostname"}
					for _, col := range names[2:] {
						projection = append(projection, "argMax("+col+",ts)")
					}
					q = "SELECT " + strings.Join(projection, ",") + " FROM cpu" + where + " GROUP BY hostname"
				} else {
					q += " ORDER BY ts DESC LIMIT 1 BY hostname"
				}
			case "influx3":
				// Two timed requests on the immutable fixture avoid a full-width
				// sort or hash join. Match each row to its own host's last time.
				ends := peerSQL("SELECT hostname,cast(max(time) as bigint) AS stamp FROM cpu"+where+" GROUP BY hostname", []string{"hostname", "stamp"})
				last := map[string]json.Number{}
				times := map[json.Number]bool{}
				var stamps []string
				for _, v := range ends {
					t := v[1].(json.Number)
					last[v[0].(string)] = t
					if !times[t] {
						stamps = append(stamps, t.String())
						times[t] = true
					}
				}
				if len(stamps) == 0 {
					return nil
				}
				var result []row
				for _, v := range peerSQL(q+" AND "+tick+" IN ("+strings.Join(stamps, ",")+")", names) {
					if v[0] == last[v[1].(string)] {
						result = append(result, v)
					}
				}
				return result
			}
		}
		return peerSQL(q, names)
	}
	bucket := fmt.Sprintf("(%s - (%s %% %d))", tick, tick, r.Interval)
	names := []string{"stamp"}
	fields := []string{bucket + " AS stamp"}
	group := bucket
	if len(r.Group) > 0 {
		names = append(names, "hostname")
		fields = append(fields, "hostname")
		group += ",hostname"
	}
	for i, a := range r.Aggregates {
		alias := fmt.Sprintf("m%d", i)
		names = append(names, alias)
		fields = append(fields, a[0]+"("+a[1]+") AS "+alias)
	}
	q := "SELECT " + strings.Join(fields, ",") + " FROM cpu" + where + " GROUP BY " + group
	if r.Order == "desc" {
		q += fmt.Sprintf(" ORDER BY stamp DESC LIMIT %d", r.Limit)
	}
	return peerSQL(q, names)
}

func peerCount() int {
	if *peer == "influx1" {
		s := selectSQL("SELECT count(usage_user) FROM cpu")
		if len(s) == 0 {
			return 0
		}
		n, e := s[0].Values[0][1].(json.Number).Int64()
		check(e)
		return int(n)
	}
	rows := peerSQL("SELECT count(*) AS n FROM cpu", []string{"n"})
	n, e := rows[0][0].(json.Number).Int64()
	check(e)
	return int(n)
}

func peerLoad(f *os.File, ref *reference) {
	cols := cpuColumns()
	cols[0] = "ts"
	decl := []string{"ts BIGINT"}
	for i, name := range cols[1:] {
		typ := "BIGINT"
		if i < 10 {
			typ = "TEXT"
			if *peer == "clickhouse" {
				typ = "LowCardinality(String)"
			}
		}
		decl = append(decl, name+" "+typ)
	}
	create := "CREATE TABLE cpu (" + strings.Join(decl, ",") + ")"
	switch *peer {
	case "timescale":
		var err error
		dsn := os.Getenv("TSBS_POSTGRES_DSN")
		if dsn == "" {
			panic("expected TSBS_POSTGRES_DSN for a disposable database")
		}
		pg, err = sql.Open("postgres", dsn)
		check(err)
		for _, q := range []string{"CREATE EXTENSION IF NOT EXISTS timescaledb", create, "SELECT create_hypertable('cpu','ts',chunk_time_interval => 86400000000000)", "CREATE INDEX ON cpu(hostname,ts DESC)"} {
			_, err = pg.Exec(q)
			check(err)
		}
	case "clickhouse":
		send("/", []byte(create+" ENGINE = MergeTree ORDER BY (hostname,ts) SETTINGS fsync_after_insert=1"), "text/plain")
	case "influx1", "influx3", "questdb":
	default:
		panic("unknown peer")
	}
	t := time.Now()
	if *peer == "timescale" || *peer == "clickhouse" {
		for i := 0; i < len(ref.values); i += *loadBatch {
			var b bytes.Buffer
			var tx *sql.Tx
			var stmt *sql.Stmt
			var e error
			if pg != nil {
				tx, e = pg.Begin()
				check(e)
				stmt, e = tx.Prepare(pq.CopyIn("cpu", cols...))
				check(e)
			}
			for j := i; j < min(i+*loadBatch, len(ref.values)); j++ {
				vals := make(row, len(cols))
				vals[0] = start.UnixNano() + int64(j/len(ref.tags))*int64(step)
				copy(vals[1:], ref.tags[j%len(ref.tags)])
				for k, v := range ref.values[j] {
					vals[11+k] = int64(v)
				}
				if pg != nil {
					_, e = stmt.Exec(vals...)
					check(e)
				} else {
					b.Write(encode(vals))
					b.WriteByte('\n')
				}
			}
			if pg != nil {
				_, e = stmt.Exec()
				check(e)
				check(stmt.Close())
				check(tx.Commit())
			} else {
				send("/?query="+url.QueryEscape("INSERT INTO cpu FORMAT JSONCompactEachRow"), b.Bytes(), "application/json")
			}
		}
	} else {
		path := map[string]string{"influx1": "/write?db=tsbs", "influx3": "/api/v3/write_lp?db=tsbs&precision=nanosecond&accept_partial=false&no_sync=false", "questdb": "/write?precision=n"}[*peer]
		scan := bufio.NewScanner(f)
		var b bytes.Buffer
		for i := 1; scan.Scan(); i++ {
			b.Write(scan.Bytes())
			b.WriteByte('\n')
			if i%*loadBatch == 0 {
				send(path, b.Bytes(), "text/plain")
				b.Reset()
			}
		}
		check(scan.Err())
		if b.Len() > 0 {
			send(path, b.Bytes(), "text/plain")
		}
	}
	elapsed := time.Since(t).Seconds()
	for peerCount() != len(ref.values) {
		if time.Since(t).Seconds() > elapsed+60 {
			panic("loaded count mismatch")
		}
		time.Sleep(100 * time.Millisecond)
	}
	report(object{"peer": *peer, "rows": len(ref.values), "ack_s": elapsed, "rows_s": float64(len(ref.values)) / elapsed, "visible_s": time.Since(t).Seconds()})
}
