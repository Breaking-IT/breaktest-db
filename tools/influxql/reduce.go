package main

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/influxdata/influxdb/query"
	iq "github.com/influxdata/influxql"
)

// Return a shard reduction, leaving final merging, fill and expressions to
// InfluxQL. Never push down integer sums through a float accumulator.
func (s *store) reduce(ctx context.Context, m *iq.Measurement, t *table, call *iq.Call, opt query.IteratorOptions) (query.Iterator, bool, error) {
	it, handled, err := s.reduceFields(ctx, m, t, call, opt, s.reductions)
	// An unusually wide projection can exceed the engine's cell budget
	// even when the individual reductions fit. Keep the original bounds.
	if len(s.reductions) > 1 && err != nil && strings.Contains(err.Error(), "narrow dataset aggregation") {
		return s.reduceFields(ctx, m, t, call, opt, nil)
	}
	return it, handled, err
}

func (s *store) reduceFields(ctx context.Context, m *iq.Measurement, t *table, call *iq.Call, opt query.IteratorOptions, fields []selector) (query.Iterator, bool, error) {
	if len(opt.Aux) > 0 || opt.Location != nil && opt.Location != time.UTC || opt.Interval.Offset != 0 {
		return nil, false, nil
	}
	field := call.Args[0].(*iq.VarRef).Val
	integerSum := t.fields[field] == iq.Integer && call.Name == "sum"
	dims := slices.Clone(opt.GetDimensions())
	slices.Sort(dims)
	plan, ok := s.reductionPlan(m.Name, t, selector{call.Name, field}, len(dims)+1, fields, false)
	if !ok {
		return nil, false, nil
	}
	sql, ok := reductionSQL(m.Name, t, opt, plan, dims)
	if !ok || sql == "" {
		return nil, ok, nil
	}
	s.fetch.Lock()
	defer s.fetch.Unlock()
	bucket := opt.Interval.Duration
	keyCount := len(dims)
	if bucket > 0 {
		keyCount++
	}
	rows, err := s.reductionRows(t, sql, plan, keyCount, bucket > 0)
	if err != nil {
		return nil, true, err
	}
	byID := map[string]*group{}
	// A single tag is common on high-cardinality time series. Encode it
	// only once per series instead of allocating a map for every bucket.
	single := map[string]query.Tags{}
	for _, original := range rows {
		row := original
		if bucket > 0 {
			row = row[1:]
		}
		var tags query.Tags
		if len(dims) == 1 {
			if key, ok := row[0].(string); ok && key != "" {
				var hit bool
				tags, hit = single[key]
				if !hit {
					tags = query.NewTags(map[string]string{dims[0]: key})
					single[key] = tags
				}
			} else if row[0] != nil {
				return nil, false, nil
			}
			row = row[1:]
		} else if len(dims) > 0 {
			kv := map[string]string{}
			for j, k := range dims {
				if v, ok := row[j].(string); ok && v != "" {
					kv[k] = v
				} else if row[j] != nil {
					return nil, false, nil
				}
			}
			tags = query.NewTags(kv)
			row = row[len(dims):]
		}
		n, ok := row[plan.count].(int64)
		if !ok {
			return nil, true, fmt.Errorf("missing reduction count")
		}
		if n == 0 {
			continue
		}
		if row[plan.value] == nil {
			return nil, true, fmt.Errorf("missing reduction value")
		}
		if call.Name == "mean" && n > math.MaxUint32 {
			return nil, true, fmt.Errorf("mean sample count exceeds shard capacity")
		}
		g := byID[tags.ID()]
		if g == nil {
			if len(byID) >= 10000 {
				return nil, true, fmt.Errorf("too many series")
			}
			g = &group{tags: tags}
			byID[tags.ID()] = g
		}
		g.rows = append(g.rows, original)
	}
	groups, stats := ordered(byID, opt)
	if len(groups) == 0 {
		return nil, true, nil
	}
	name := m.Name
	if opt.StripName {
		name = ""
	}
	timestamp := func(r []any) int64 {
		if bucket > 0 {
			return r[0].(int64)
		}
		return opt.StartTime
	}
	value, count := keyCount+plan.value, keyCount+plan.count
	if call.Name == "count" || integerSum {
		return &points[query.IntegerPoint]{ctx, groups, stats, func(tags query.Tags, r []any) *query.IntegerPoint {
			return &query.IntegerPoint{Name: name, Tags: tags, Time: timestamp(r), Value: r[value].(int64)}
		}}, true, nil
	}
	return &points[query.FloatPoint]{ctx, groups, stats, func(tags query.Tags, r []any) *query.FloatPoint {
		p := &query.FloatPoint{Name: name, Tags: tags, Time: timestamp(r), Value: r[value].(float64)}
		if call.Name == "mean" {
			p.Aggregated = uint32(r[count].(int64))
		}
		return p
	}}, true, nil
}

// Iterators need a sample count. Direct native SUM already returns NULL
// for an empty field, so it needs no extra count accumulator.
// Share that column across all consumers of the same field.
type reductionPlan struct {
	terms        []string
	floating     []bool
	count, value int
	shared       bool
}

func (s *store) reductionPlan(name string, t *table, want selector, reserved int, list []selector, direct bool) (reductionPlan, bool) {
	if !slices.Contains(list, want) || len(list)*2+reserved > 64 {
		list = []selector{want}
	}
	plan := reductionPlan{count: -1, value: -1}
	add := func(term string, floating bool) int {
		if i := slices.Index(plan.terms, term); i >= 0 {
			return i
		}
		plan.terms = append(plan.terms, term)
		plan.floating = append(plan.floating, floating)
		return len(plan.terms) - 1
	}
	for _, r := range list {
		typ, ok := t.fields[r.field]
		if !ok || (r.op != "count" && typ != iq.Integer && typ != iq.Float) {
			continue
		}
		k := r.field
		if mapped, ok := s.schema[name].Fields[k]; ok {
			k = mapped
		}
		if !identifier.MatchString(k) {
			continue
		}
		if r.op != "mean" && r.op != "sum" && r.op != "count" {
			continue
		}
		count := -1
		if !direct || r.op != "sum" {
			count = add(fmt.Sprintf("count(%q)", k), false)
		}
		value := count
		if r.op != "count" {
			op := r.op
			if op == "mean" {
				op = "avg"
			}
			value = add(fmt.Sprintf("%s(%q)", op, k), op == "avg" || typ == iq.Float)
		}
		if r == want {
			plan.count, plan.value = count, value
		}
	}
	plan.shared = len(list) > 1
	return plan, plan.value >= 0
}

func reductionInt(v any) (int64, error) {
	switch n := v.(type) {
	case int64:
		return n, nil
	case json.Number:
		return n.Int64()
	}
	return 0, fmt.Errorf("expected signed integer reduction")
}
func reductionFloat(v any) (float64, error) {
	switch n := v.(type) {
	case float64:
		return n, nil
	case int64:
		return float64(n), nil
	case json.Number:
		return n.Float64()
	}
	return 0, fmt.Errorf("expected numeric reduction")
}

func reductionSQL(name string, t *table, opt query.IteratorOptions, plan reductionPlan, dims []string) (string, bool) {
	expr := strings.Join(plan.terms, ", ")
	lo, hi := t.bounds(opt.StartTime, opt.EndTime)
	if opt.EndTime < 0 || lo > hi {
		return "", true
	}
	where := fmt.Sprintf(" WHERE time >= %d AND time <= %d", lo, hi)
	pred, ok := t.predicate(opt.Condition, false)
	if !ok {
		return "", false
	}
	for _, cond := range pred.conditions {
		where += " AND " + cond
	}
	var keys []string
	for _, key := range dims {
		if _, ok := t.tags[key]; !ok || !identifier.MatchString(key) || key == "bucket" {
			return "", false
		}
		keys = append(keys, fmt.Sprintf("%q", key))
	}
	if len(keys) > 0 {
		expr = strings.Join(keys, ", ") + ", " + expr
	}
	bucket := opt.Interval.Duration
	if bucket > 0 {
		if int64(bucket)%t.tick != 0 {
			return "", false
		}
		expr = fmt.Sprintf("time_bucket('%dns',time) AS bucket, %s", int64(bucket), expr)
		keys = append([]string{"bucket"}, keys...)
	}
	if len(keys) > 0 {
		where += " GROUP BY " + strings.Join(keys, ", ")
	}
	if bucket > 0 {
		where += " ORDER BY bucket"
		if !opt.Ascending {
			where += " DESC"
		}
	}
	sql := "SELECT " + expr + " FROM \"" + name + "\"" + where
	return sql, true
}

// The complete SQL keys the statement-local cache, including bounds,
// filters, group dimensions and ordering. Cached rows are immutable.
func (s *store) reductionRows(t *table, sql string, plan reductionPlan, keyCount int, timed bool) ([][]any, error) {
	rows, found := t.data[sql]
	if !found {
		var r result
		var err error
		if s.native != nil {
			// Keep machine numbers across the native bridge.
			r, err = s.native(sql, nil, true)
		} else {
			r, err = s.sql(sql)
		}
		if err != nil {
			return nil, err
		}
		if len(r.Rows) > maxRows {
			return nil, fmt.Errorf("too many buckets")
		}
		// Normalize the immutable result once. Iterators keep references
		// to these rows, even when several fields share a time bucket.
		for _, row := range r.Rows {
			if len(row) != keyCount+len(plan.terms) {
				return nil, fmt.Errorf("unexpected reduction row width")
			}
			if timed {
				tick, e := reductionInt(row[0])
				if e != nil {
					return nil, e
				}
				if _, native := row[0].(int64); !native || t.tick != 1 {
					row[0] = tick * t.tick
				}
			}
			for i, v := range row[keyCount:] {
				if v == nil {
					continue
				}
				if plan.floating[i] {
					if _, native := v.(float64); !native {
						row[keyCount+i], err = reductionFloat(v)
					}
				} else {
					if _, native := v.(int64); !native {
						row[keyCount+i], err = reductionInt(v)
					}
				}
				if err != nil {
					return nil, err
				}
			}
		}
		rows = r.Rows
		if plan.shared {
			t.data[sql] = rows
		}
	}
	return rows, nil
}
