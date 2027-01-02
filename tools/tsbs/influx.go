package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"net/url"
	"slices"
	"strings"
	"time"

	d "github.com/timescale/tsbs/cmd/tsbs_generate_queries/uses/devops"
	sim "github.com/timescale/tsbs/pkg/data/usecases/devops"
)

func cpuColumns() []string {
	cols := []string{"time"}
	for _, k := range sim.MachineTagKeys {
		cols = append(cols, string(k))
	}
	return append(cols, d.GetAllCPUMetrics()...)
}

// Use the same typed columns for both protocols. The dynamic route preserves
// the measurement and tag/field namespaces required by the reverse mapping.
func route() object {
	tags, fields := object{}, object{}
	for _, k := range sim.MachineTagKeys {
		tags[string(k)] = string(k)
	}
	for _, k := range d.GetAllCPUMetrics() {
		fields[k] = k
	}
	mapping := object{"aliases_only": true, "tag_aliases": tags, "field_aliases": fields}
	return object{"tsbs": object{"dataset": "tsbs", "token_env": "BREAKTEST_DB_INFLUX_TOKEN", "default_table": "cpu", "capture_measurement": true, "measurement_column": "measurement", "tables": object{"cpu": mapping}}}
}

type series struct {
	Tags    map[string]string
	Columns []string
	Values  []row
}

func selectSQL(sql string) []series {
	form := url.Values{"db": {"tsbs"}, "epoch": {"ns"}, "q": {sql}}
	var response struct {
		Results []struct {
			Series []series
			Error  string
		}
	}
	dec := json.NewDecoder(bytes.NewReader(post("influxql", []byte(form.Encode()))))
	dec.UseNumber()
	check(dec.Decode(&response))
	if len(response.Results) != 1 || response.Results[0].Error != "" {
		panic("failed InfluxQL: " + sql)
	}
	return response.Results[0].Series
}

func rawSQL(sql string) []row {
	var out []row
	for _, s := range selectSQL(sql) {
		indexes := make([]int, 0, len(s.Columns))
		for _, c := range cpuColumns() {
			idx := slices.Index(s.Columns, c)
			if idx < 0 && c == "hostname" && s.Tags[c] != "" {
				indexes = append(indexes, -1)
				continue
			}
			if idx < 0 {
				panic("missing InfluxQL column " + c)
			}
			indexes = append(indexes, idx)
		}
		for _, v := range s.Values {
			r := make(row, len(indexes))
			for j, k := range indexes {
				if k < 0 {
					r[j] = s.Tags["hostname"]
				} else {
					r[j] = v[k]
				}
			}
			out = append(out, r)
		}
	}
	return out
}

func where(lo, hi int64, host string) string {
	clause := fmt.Sprintf(" FROM cpu WHERE time >= %d AND time < %d", lo, hi)
	if host != "" {
		clause += " AND hostname = '" + host + "'"
	}
	return clause
}

var hostPages = flag.Bool("host-pages", false, "split wide InfluxDB 1.8 host groups by final hostname digit")

func influxQuery(r request) []row {
	// Match native JSON's output budgets. Never split a time bucket or
	// merge partial means. timed() verifies the complete logical response.
	if *paged && *peer == "" && len(r.Group) > 0 && r.Interval > 0 {
		buckets := min(100000 / *scale, 500000/(*scale*(len(r.Aggregates)+1)))
		var rows []row
		end := r.End
		for r.Start < end {
			r.End = min(end, (r.Start/r.Interval+int64(buckets))*r.Interval)
			rows = append(rows, influxPage(r, "")...)
			r.Start = r.End
		}
		return rows
	}
	// Every simulated host_N belongs to exactly one suffix. Never split
	// an aggregate group, and time all calls before checking the full result.
	allRaw := r.Interval == 0 && len(r.Filters) == 1 && r.Filters[0][0] == "usage_user"
	if *hostPages && *peer == "influx1" && (allRaw || len(r.Latest) > 0 || (len(r.Group) > 0 && len(r.Aggregates) >= 5)) {
		var rows []row
		for digit := 0; digit < 10; digit++ {
			rows = append(rows, influxPage(r, fmt.Sprintf(" AND hostname =~ /%d$/", digit))...)
		}
		return rows
	}
	return influxPage(r, "")
}

func influxPage(r request, suffix string) []row {
	if len(r.Latest) > 0 {
		return rawSQL("SELECT *" + where(r.Start, r.End, "") + suffix + " GROUP BY hostname ORDER BY time DESC LIMIT 1")
	}
	if r.Interval == 0 {
		host := ""
		for _, f := range r.Filters {
			if f[0] == "hostname" {
				host = f[2].(string)
			}
		}
		width := r.End - r.Start
		if host == "" && *peer != "influx1" {
			width = int64(20000 / *scale) * int64(step)
		}
		var out []row
		for lo := r.Start; lo < r.End; lo += width {
			sql := "SELECT *" + where(lo, min(r.End, lo+width), host) + suffix + " AND usage_user > 90"
			out = append(out, rawSQL(sql)...)
		}
		return out
	}
	sql := aggregateSQL(r)
	if suffix != "" {
		sql = strings.Replace(sql, " GROUP BY ", suffix+" GROUP BY ", 1)
	}
	var out []row
	for _, s := range selectSQL(sql) {
		for _, v := range s.Values {
			if len(r.Group) > 0 {
				v = slices.Insert(v, 1, any(s.Tags["hostname"]))
			}
			out = append(out, v)
		}
	}
	return out
}

// Emit the complete projection, hostname predicate and grouping in one
// statement. No client-side combination of partial aggregate results.
func aggregateSQL(r request) string {
	var fields []string
	for _, m := range r.Aggregates {
		op := m[0]
		if op == "avg" {
			op = "mean"
		}
		fields = append(fields, fmt.Sprintf("%s(%s) AS %s", op, m[1], m[1]))
	}
	sql := "SELECT " + strings.Join(fields, ",") + where(r.Start, r.End, "")
	for _, f := range r.Filters {
		if f[0] != "hostname" {
			panic("unsupported aggregate filter")
		}
		var terms []string
		if f[1] == "eq" {
			terms = []string{f[2].(string)}
		} else {
			terms = f[2].([]string)
		}
		sql += " AND (hostname = '" + strings.Join(terms, "' OR hostname = '") + "')"
	}
	width := "1m"
	if r.Interval == int64(time.Hour) {
		width = "1h"
	}
	sql += " GROUP BY time(" + width + ")"
	if len(r.Group) > 0 {
		sql += ",hostname"
	}
	sql += " fill(none)"
	if r.Order == "desc" {
		sql += fmt.Sprintf(" ORDER BY time DESC LIMIT %d", r.Limit)
	}
	return sql
}
