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

// Operation and Fields are retained for 0.1.0 dashboard targets.
type query struct {
	CalendarZone                                    string
	Run                                             string
	TagFilters                                      selections
	Dataset, Table, Mode, Operation, Separator      string
	Fields, GroupBy, Legends                        []string
	Filters, Calculate                              []json.RawMessage
	Compare                                         json.RawMessage
	Fill                                            string
	Columns, OrderBy                                []string
	Limit, Offset                                   *int
	Aliases                                         map[string]string
	Complement, DisableCompression, ReplayIntervals bool
	IntervalMsOverride                              int64
	Aggregates                                      [][]any
	Explain, Profile                                bool
	UseRollups                                      *bool
	Origin                                          *int64
}
type columns struct {
	Plan, Profile   json.RawMessage
	BaselinePlan    json.RawMessage `json:"baseline_plan"`
	BaselineProfile json.RawMessage `json:"baseline_profile"`
	Columns         []string
	Times           []int64
	Groups          [][]any
	Offsets         []int
	GroupIDs        []int `json:"group_ids"`
	Values          [][]*float64
}

func (d *source) execute(ctx context.Context, b backend.DataQuery) (*data.Frame, error) {
	var q query
	if err := json.Unmarshal(b.JSON, &q); err != nil {
		return nil, err
	}
	if q.Dataset == "" {
		q.Dataset = strings.TrimSpace(strings.Split(d.cfg.Datasets, ",")[0])
	}
	if q.Mode != "runTags" && !identifier.MatchString(q.Table) {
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
	if q.Mode == "runTags" {
		return d.runFrame(ctx, q, start, end, step)
	}
	schema, err := d.schema(ctx, q.Dataset, false)
	if err != nil {
		return nil, err
	}
	fields, ok := schema.Tables[q.Table]
	if !ok {
		return nil, fmt.Errorf("unknown table %q", q.Table)
	}
	timeType := fields[0].Type
	switch q.Mode {
	case "dailySum", "latestRate", "dayIncrease", "positiveRate":
		if timeType != "timestamp_us" {
			return nil, fmt.Errorf("replay counters require timestamp_us")
		}
		return d.counters(ctx, q, start, end, step)
	case "gauge":
		start = max(0, end-120000)
		step = 1000
		q.Operation = "last"
	case "", "aggregate", "raw", "rollup":
	default:
		return nil, fmt.Errorf("unsupported query mode")
	}
	lo, hi, width, err := bounds(start, end, step, ticksPerSecond[timeType])
	if err != nil || lo >= hi {
		return nil, err
	}
	params := map[string]any{"table": q.Table, "start": lo, "end": hi, "format": "columnar"}
	if len(q.Filters) > 0 && q.Mode != "rollup" {
		if err := restoreLists(q.Filters, fields); err != nil {
			return nil, err
		}
		params["filters"] = q.Filters
	}
	if q.Mode == "raw" || q.Mode == "rollup" {
		return d.table(ctx, q, params, schema, width)
	}
	return d.aggregate(ctx, q, params, timeType, width)
}

func (d *source) aggregate(ctx context.Context, q query, params map[string]any, timeType string, width int64) (*data.Frame, error) {
	legacy := q.Aggregates == nil
	if legacy {
		if q.Operation == "" {
			q.Operation = "avg"
		}
		for _, field := range q.Fields {
			q.Aggregates = append(q.Aggregates, []any{q.Operation, field})
		}
	}
	if len(q.Aggregates) < 1 || len(q.Aggregates) > 64 {
		return nil, fmt.Errorf("select 1–64 measures")
	}
	if q.Mode == "gauge" {
		for _, pair := range q.Aggregates {
			if len(pair) != 2 || pair[0] != "last" {
				return nil, fmt.Errorf("gauges require last")
			}
		}
	} else {
		if q.Fill != "" && q.Fill != "none" {
			params["fill"] = q.Fill
		}
		if len(q.Calculate) > 0 {
			params["calculate"] = q.Calculate
		}
		if len(q.Compare) > 0 {
			params["compare"] = q.Compare
		}
	}
	if q.CalendarZone != "" && q.Mode != "gauge" {
		if q.Origin != nil || q.IntervalMsOverride != 0 || len(q.Compare) > 0 || len(q.Calculate) > 0 || (q.Fill != "" && q.Fill != "none") {
			return nil, fmt.Errorf("calendar days require no fixed interval, origin, comparison, calculation or fill")
		}
		params["calendar"] = "day"
		params["timezone"] = q.CalendarZone
	} else {
		params["interval"] = width
	}
	params["aggregates"] = q.Aggregates
	if q.UseRollups != nil {
		params["use_rollups"] = *q.UseRollups
	}
	if q.Origin != nil {
		params["origin"] = *q.Origin
	}
	if q.Explain {
		params["explain"] = true
	}
	if q.Profile {
		params["profile"] = true
	}
	if len(q.GroupBy) > 0 {
		params["group_by"] = q.GroupBy
	}
	var c columns
	m, err := d.post(ctx, q.Dataset, "aggregate", params, q.DisableCompression, &c)
	if err != nil {
		return nil, err
	}
	// Use server labels for mixed measures and generated comparison columns.
	// Keep the original legends of saved operation + fields targets.
	firstMeasure := 1 + len(q.GroupBy)
	if len(c.Columns) != firstMeasure+len(c.Values) || len(c.Values) < len(q.Aggregates) {
		return nil, fmt.Errorf("invalid aggregate column count")
	}
	if !legacy {
		q.Fields = c.Columns[firstMeasure:]
	} else {
		q.Fields = append(q.Fields, c.Columns[firstMeasure+len(q.Fields):]...)
	}
	m.TimeType, m.Plan, m.Profile = timeType, c.Plan, c.Profile
	m.BaselinePlan, m.BaselineProfile = c.BaselinePlan, c.BaselineProfile
	return q.frame(c, m)
}

func (q query) frame(c columns, m stats) (*data.Frame, error) {
	ticks := ticksPerSecond[m.TimeType]
	if ticks == 0 || len(q.Fields) == 0 {
		return nil, fmt.Errorf("missing time type or fields")
	}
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
		times[i] = instant(t, ticks)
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
