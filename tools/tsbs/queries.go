package main

import (
	d "github.com/timescale/tsbs/cmd/tsbs_generate_queries/uses/devops"
	"github.com/timescale/tsbs/cmd/tsbs_generate_queries/utils"
	"github.com/timescale/tsbs/pkg/query"
	"time"
)

type family struct {
	name string
	make utils.QueryFillerMaker
}

var suite = []family{
	{"single-groupby-1-1-1", d.NewSingleGroupby(1, 1, 1)},
	{"single-groupby-1-1-12", d.NewSingleGroupby(1, 1, 12)},
	{"single-groupby-1-8-1", d.NewSingleGroupby(1, 8, 1)},
	{"single-groupby-5-1-1", d.NewSingleGroupby(5, 1, 1)},
	{"single-groupby-5-1-12", d.NewSingleGroupby(5, 1, 12)},
	{"single-groupby-5-8-1", d.NewSingleGroupby(5, 8, 1)},
	{"cpu-max-all-1", d.NewMaxAllCPU(1, d.MaxAllDuration)},
	{"cpu-max-all-8", d.NewMaxAllCPU(8, d.MaxAllDuration)},
	{"double-groupby-1", d.NewGroupBy(1)},
	{"double-groupby-5", d.NewGroupBy(5)},
	{"double-groupby-all", d.NewGroupBy(d.GetCPUMetricsLen())},
	{"high-cpu-1", d.NewHighCPU(1)},
	{"high-cpu-all", d.NewHighCPU(0)},
	{"lastpoint", d.NewLastPointPerHost},
	{"groupby-orderby-limit", d.NewGroupByOrderByLimit},
}

type generator struct{ *d.Core }
type request struct {
	Format     string      `json:"format,omitempty"`
	Columns    []string    `json:"columns,omitempty"`
	Origin     int64       `json:"origin,omitempty"`
	Order      string      `json:"order,omitempty"`
	Limit      int         `json:"limit,omitempty"`
	Table      string      `json:"table"`
	Start      int64       `json:"start"`
	End        int64       `json:"end"`
	Interval   int64       `json:"interval,omitempty"`
	Aggregates [][2]string `json:"aggregates,omitempty"`
	Filters    [][]any     `json:"filters,omitempty"`
	Group      []string    `json:"group_by,omitempty"`
	Latest     []string    `json:"latest_by,omitempty"`
}
type cpuQuery struct {
	*query.HTTP
	request
}

func (g generator) GenerateEmptyQuery() query.Query {
	return &cpuQuery{query.NewHTTP(), request{Table: "cpu", Start: g.Interval.StartUnixNano(), End: g.Interval.EndUnixNano()}}
}
func (g generator) window(q query.Query, span time.Duration, n int) *request {
	r := &q.(*cpuQuery).request
	w := g.Interval.MustRandWindow(span)
	r.Start, r.End = w.StartUnixNano(), w.EndUnixNano()
	if n > 0 {
		h, err := g.GetRandomHosts(n)
		check(err)
		if n == 1 {
			r.Filters = [][]any{{"hostname", "eq", h[0]}}
		} else {
			r.Filters = [][]any{{"hostname", "in", h}}
		}
	}
	return r
}
func (r *request) metrics(op string, count int, width time.Duration) {
	r.Interval = int64(width)
	for _, m := range d.GetAllCPUMetrics()[:count] {
		r.Aggregates = append(r.Aggregates, [2]string{op, m})
	}
}
func (g generator) GroupByTime(q query.Query, h, m int, span time.Duration) {
	g.window(q, span, h).metrics("max", m, time.Minute)
}
func (g generator) MaxAllCPU(q query.Query, h int, span time.Duration) {
	g.window(q, span, h).metrics("max", d.GetCPUMetricsLen(), time.Hour)
}
func (g generator) GroupByTimeAndPrimaryTag(q query.Query, m int) {
	r := g.window(q, d.DoubleGroupByDuration, 0)
	r.Group = []string{"hostname"}
	r.metrics("avg", m, time.Hour)
}
func (g generator) HighCPUForHosts(q query.Query, h int) {
	r := g.window(q, d.HighCPUDuration, h)
	r.Filters = append(r.Filters, []any{"usage_user", "gt", 90})
}
func (g generator) LastPointPerHost(q query.Query) {
	q.(*cpuQuery).Latest = []string{"hostname"}
}
func (g generator) GroupByOrderByLimit(q query.Query) {
	r := g.window(q, time.Hour, 0)
	r.metrics("max", 1, time.Minute)
	r.Start = g.Interval.StartUnixNano()
	r.Order = "desc"
	r.Limit = 5
}
