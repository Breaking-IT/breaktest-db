package main

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/grafana/grafana-plugin-sdk-go/backend"
	"github.com/grafana/grafana-plugin-sdk-go/data"
)

// Dataset timestamps are in microseconds. Grafana end bounds are inclusive.
type query struct {
	Dataset, Table, Mode, Operation, Separator      string
	Fields, GroupBy, Legends                        []string
	Filters                                         [][]string
	Aliases                                         map[string]string
	Complement, DisableCompression, ReplayIntervals bool
	IntervalMsOverride                              int64
}
type columns struct {
	Times    []int64
	Groups   [][]any
	Offsets  []int
	GroupIDs []int `json:"group_ids"`
	Values   [][]*float64
}

func (d *source) execute(ctx context.Context, b backend.DataQuery) (*data.Frame, error) {
	var q query
	if err := json.Unmarshal(b.JSON, &q); err != nil {
		return nil, err
	}
	if q.Dataset == "" {
		q.Dataset = strings.TrimSpace(strings.Split(d.cfg.Datasets, ",")[0])
	}
	if !identifier.MatchString(q.Table) {
		return nil, fmt.Errorf("choose a table")
	}
	start, end := b.TimeRange.From.UnixMilli(), b.TimeRange.To.UnixMilli()
	if start < 0 || end < start || end > math.MaxInt64/1000-1 {
		return nil, fmt.Errorf("invalid time range")
	}
	step := q.IntervalMsOverride
	if step == 0 && q.ReplayIntervals {
		switch {
		case end-start <= 3600000:
			step = 10000
		case end-start <= 21600000:
			step = 60000
		default:
			step = 300000
		}
	}
	if step == 0 {
		step = max(1000, b.Interval.Milliseconds())
	}
	if step < 1 || step > math.MaxInt64/1000 {
		return nil, fmt.Errorf("invalid interval")
	}
	switch q.Mode {
	case "dailySum", "latestRate", "dayIncrease", "positiveRate":
		return d.counters(ctx, q, start, end, step)
	case "gauge":
		start = max(0, end-120000)
		step = 1000
		q.Operation = "last"
	case "", "aggregate":
	default:
		return nil, fmt.Errorf("unsupported query mode")
	}
	if len(q.Fields) < 1 || len(q.Fields) > 64 {
		return nil, fmt.Errorf("select 1–64 fields")
	}
	if q.Operation == "" {
		q.Operation = "avg"
	}
	aggs := make([][2]string, len(q.Fields))
	for i, f := range q.Fields {
		aggs[i] = [2]string{q.Operation, f}
	}
	params := map[string]any{"table": q.Table, "start": start * 1000, "end": end*1000 + 1, "interval": step * 1000, "aggregates": aggs, "format": "columnar"}
	if len(q.GroupBy) > 0 {
		params["group_by"] = q.GroupBy
	}
	if len(q.Filters) > 0 {
		params["filters"] = q.Filters
	}
	var c columns
	m, err := d.post(ctx, q.Dataset, "aggregate", params, q.DisableCompression, &c)
	if err != nil {
		return nil, err
	}
	return q.frame(c, m)
}
func (q query) frame(c columns, m stats) (*data.Frame, error) {
	n := len(c.Times)
	if len(c.Offsets) != n+1 || c.Offsets[0] != 0 || c.Offsets[n] != len(c.GroupIDs) || len(c.Values) != len(q.Fields) {
		return nil, fmt.Errorf("invalid columnar shape")
	}
	if n == 0 {
		return nil, nil
	}
	if len(c.Groups) == 0 || len(c.Groups) > 10000/len(q.Fields) || n > 5000000/len(c.Groups)/len(q.Fields) {
		return nil, fmt.Errorf("narrow query to reduce frame size")
	}
	for _, v := range c.Values {
		if len(v) != len(c.GroupIDs) {
			return nil, fmt.Errorf("inconsistent measure length")
		}
	}
	if q.Separator == "" {
		q.Separator = " "
	}
	times := make([]time.Time, n)
	series := make([][]*float64, len(c.Groups)*len(q.Fields))
	names := make([]string, len(series))
	for g, group := range c.Groups {
		parts := make([]string, len(group))
		for j, v := range group {
			parts[j] = fmt.Sprint(v)
		}
		key := strings.Join(parts, q.Separator)
		if alias, ok := q.Aliases[key]; ok {
			if alias == "" {
				continue
			}
			key = alias
		}
		for j, field := range q.Fields {
			idx := g*len(q.Fields) + j
			legend := key
			if legend == "" {
				legend = field
			} else if len(q.Fields) > 1 {
				legend += " " + field
			}
			if j < len(q.Legends) && q.Legends[j] != "" {
				legend = strings.ReplaceAll(q.Legends[j], "{{group}}", key)
			}
			names[idx] = legend
			series[idx] = make([]*float64, n)
		}
	}
	for i, t := range c.Times {
		times[i] = time.UnixMicro(t).UTC()
		lo, hi := c.Offsets[i], c.Offsets[i+1]
		if lo < 0 || hi < lo || hi > len(c.GroupIDs) {
			return nil, fmt.Errorf("invalid offsets")
		}
		for k := lo; k < hi; k++ {
			g := c.GroupIDs[k]
			if g < 0 || g >= len(c.Groups) {
				return nil, fmt.Errorf("invalid group ID")
			}
			for j, values := range c.Values {
				dst := series[g*len(q.Fields)+j]
				if dst == nil {
					continue
				}
				v := values[k]
				if q.Complement && v != nil {
					x := 100 - *v
					if q.Mode == "gauge" {
						x = max(0, min(100, x))
					}
					v = &x
				}
				dst[i] = v
			}
		}
	}
	if q.Mode == "gauge" {
		times = times[n-1:]
	}
	f := data.NewFrame("", data.NewField("Time", nil, times))
	for j, col := range series {
		if col == nil {
			continue
		}
		if q.Mode == "gauge" {
			col = col[n-1:]
		}
		f.Fields = append(f.Fields, data.NewField(names[j], nil, col))
	}
	f.Meta = &data.FrameMeta{Custom: m}
	return f, nil
}
