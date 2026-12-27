package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/url"
	"slices"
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
			if idx < 0 {
				panic("missing InfluxQL column " + c)
			}
			indexes = append(indexes, idx)
		}
		for _, v := range s.Values {
			r := make(row, len(indexes))
			for j, k := range indexes {
				r[j] = v[k]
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

func influxQuery(r request) []row {
	var out []row
	if len(r.Latest) > 0 {
		// Wildcard GROUP BY is not supported. Each host has 8,640 points.
		for h := 0; h < *scale; h++ {
			sql := "SELECT *" + where(r.Start, r.End, fmt.Sprintf("host_%d", h)) + " ORDER BY time DESC LIMIT 1"
			out = append(out, rawSQL(sql)...)
		}
		return out
	}
	hosts := []string{""}
	for _, f := range r.Filters {
		if f[0] == "hostname" {
			if f[1] == "eq" {
				hosts = []string{f[2].(string)}
			} else {
				hosts = f[2].([]string)
			}
		}
	}
	if r.Interval == 0 {
		width := r.End - r.Start
		if hosts[0] == "" {
			width = int64(20000 / *scale) * int64(step)
		}
		for lo := r.Start; lo < r.End; lo += width {
			sql := "SELECT *" + where(lo, min(r.End, lo+width), hosts[0]) + " AND usage_user > 90"
			out = append(out, rawSQL(sql)...)
		}
		return out
	}
	if r.Order == "desc" {
		// Read backwards in bounded pages ending on minute boundaries.
		for hi := r.End; hi > r.Start && len(out) < r.Limit; {
			lo := max(r.Start, (hi-1)/r.Interval*r.Interval-9*r.Interval)
			sql := "SELECT max(usage_user)" + where(lo, hi, "") + " GROUP BY time(1m) fill(none) ORDER BY time DESC LIMIT " + fmt.Sprint(r.Limit-len(out))
			for _, s := range selectSQL(sql) {
				out = append(out, s.Values...)
			}
			hi = lo
		}
		return out
	}
	return aggregateSQL(r, hosts)
}

// PR 36 supports one reducer per SELECT and AND predicates. Combine
// per-host maxima, but never average averages across partial buckets.
func aggregateSQL(r request, hosts []string) []row {
	byHost := len(r.Group) > 0
	group := " GROUP BY time(1m)"
	if r.Interval == int64(time.Hour) {
		group = " GROUP BY time(1h)"
	}
	if byHost {
		group += ",hostname"
	}
	values := map[key]row{}
	for _, host := range hosts {
		for j, m := range r.Aggregates {
			op := m[0]
			if op == "avg" {
				op = "mean"
			}
			for lo := r.Start; lo < r.End; {
				hi := r.End
				if byHost {
					hi = min(hi, (lo/r.Interval+int64(40000/(*scale*360)))*r.Interval)
				}
				sql := "SELECT " + op + "(" + m[1] + ")" + where(lo, hi, host) + group + " fill(none)"
				for _, s := range selectSQL(sql) {
					for _, v := range s.Values {
						ts, e := v[0].(json.Number).Int64()
						check(e)
						k := key{ts, s.Tags["hostname"]}
						if values[k] == nil {
							values[k] = make(row, len(r.Aggregates))
						}
						old := values[k][j]
						if old != nil {
							if byHost {
								panic("duplicate average bucket")
							}
							x, e := old.(json.Number).Float64()
							check(e)
							y, e := v[1].(json.Number).Float64()
							check(e)
							if x >= y {
								continue
							}
						}
						values[k][j] = v[1]
					}
				}
				lo = hi
			}
		}
	}
	var out []row
	for k, v := range values {
		prefix := row{json.Number(fmt.Sprint(k.t))}
		if byHost {
			prefix = append(prefix, k.host)
		}
		out = append(out, append(prefix, v...))
	}
	return out
}
