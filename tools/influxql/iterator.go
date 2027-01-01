package main

import (
	"context"
	"fmt"
	"slices"
	"sort"

	"github.com/influxdata/influxdb/query"
	iq "github.com/influxdata/influxql"
)

// Retain row references only. Build typed points lazily in series/time order.
type group struct {
	tags query.Tags
	rows [][]any
}
type points[T any] struct {
	ctx       context.Context
	groups    []*group
	stats     query.IteratorStats
	makePoint func(query.Tags, []any) *T
}

func (p *points[T]) Stats() query.IteratorStats { return p.stats }
func (p *points[T]) Close() error               { p.groups = nil; return nil }
func (p *points[T]) Next() (*T, error) {
	if len(p.groups) == 0 {
		return nil, nil
	}
	if err := p.ctx.Err(); err != nil {
		return nil, err
	}
	g := p.groups[0]
	row := g.rows[0]
	g.rows = g.rows[1:]
	if len(g.rows) == 0 {
		p.groups = p.groups[1:]
	}
	return p.makePoint(g.tags, row), nil
}
func (t *table) value(row []any, k string) any {
	if i, ok := t.cols[k]; ok {
		return row[i]
	}
	return nil
}
func (s *store) CreateIterator(ctx context.Context, m *iq.Measurement, opt query.IteratorOptions) (query.Iterator, error) {
	t := s.tables[m.Name]
	if t.tick == 0 {
		return nil, nil
	}
	expr := opt.Expr
	call, aggregate := expr.(*iq.Call)
	if aggregate {
		expr = call.Args[0]
	}
	col := -1
	typ := iq.Float
	if expr != nil {
		ref, ok := expr.(*iq.VarRef)
		if !ok {
			return nil, fmt.Errorf("unexpected expression %s", expr)
		}
		typ = t.fields[ref.Val]
		if typ == iq.Unknown {
			return nil, nil
		}
		col = t.cols[ref.Val]
	}
	if aggregate {
		if call.Name == "first" || call.Name == "last" {
			if it, handled, err := s.selectPoints(ctx, m, t, call, opt); handled {
				return it, err
			}
		}
		if it, handled, err := s.reduce(ctx, m, t, call, opt); handled {
			return it, err
		}
	}
	batch, err := s.read(m.Name, t, opt.StartTime, opt.EndTime, &opt)
	if err != nil {
		return nil, err
	}
	dims := opt.GetDimensions()
	byID := map[string]*group{}
	pred, compiled := t.predicate(opt.Condition, false)
	env := map[string]any{"_name": m.Name}
	// Native batches are already partitioned. Resolve tags once for each
	// nonempty series, even when residual InfluxQL predicates drop rows.
	sizes := batch.seriesSizes
	if len(sizes) == 0 {
		sizes = []int{len(batch.Rows)}
	}
	rowsLeft := batch.Rows
	for _, size := range sizes {
		rows := rowsLeft[:size]
		rowsLeft = rowsLeft[size:]
		var current *group
		for i := range rows {
			idx := i
			if !opt.Ascending {
				idx = len(rows) - 1 - i
			}
			row := rows[idx]
			if col >= 0 && row[col] == nil {
				continue
			}
			if col < 0 {
				hasField := false
				for _, a := range opt.Aux {
					if t.fields[a.Val] != iq.Unknown && t.value(row, a.Val) != nil {
						hasField = true
						break
					}
				}
				if !hasField {
					continue
				}
			}
			if compiled {
				if !pred.matches(row) {
					continue
				}
			} else if opt.Condition != nil {
				for k, j := range t.cols {
					env[k] = row[j]
					if _, tag := t.tags[k]; tag && row[j] == nil {
						env[k] = ""
					}
				}
				if !iq.EvalBool(opt.Condition, env) {
					continue
				}
			}
			if current == nil || s.native == nil {
				var tags query.Tags
				if len(dims) > 0 {
					kv := map[string]string{}
					for _, k := range dims {
						if v, ok := t.value(row, k).(string); ok && v != "" {
							kv[k] = v
						}
					}
					tags = query.NewTags(kv)
				}
				g := byID[tags.ID()]
				if g == nil {
					if len(byID) >= 10000 {
						return nil, fmt.Errorf("too many series")
					}
					g = &group{tags: tags}
					byID[tags.ID()] = g
				}
				current = g
			}
			current.rows = append(current.rows, row)
		}
	}
	groups, stats := ordered(byID, opt)
	name := m.Name
	if opt.StripName {
		name = ""
	}
	aux := func(row []any) []any {
		if len(opt.Aux) == 0 {
			return nil
		}
		vals := make([]any, len(opt.Aux))
		for j, a := range opt.Aux {
			vals[j] = t.value(row, a.Val)
		}
		return vals
	}
	it, err := typedPoints(ctx, name, groups, stats, typ, col, aux)
	if err != nil {
		return nil, err
	}
	if aggregate {
		return query.NewCallIterator(it, opt)
	}
	return it, nil
}

func typedPoints(ctx context.Context, name string, groups []*group, stats query.IteratorStats, typ iq.DataType, col int, aux func([]any) []any) (query.Iterator, error) {
	var it query.Iterator
	switch typ {
	case iq.Float:
		it = &points[query.FloatPoint]{ctx, groups, stats, func(tags query.Tags, r []any) *query.FloatPoint {
			var v float64
			if col >= 0 {
				v = r[col].(float64)
			}
			return &query.FloatPoint{Name: name, Time: r[0].(int64), Tags: tags, Value: v, Aux: aux(r)}
		}}
	case iq.Unsigned:
		it = &points[query.UnsignedPoint]{ctx, groups, stats, func(tags query.Tags, r []any) *query.UnsignedPoint {
			v := r[col].(uint64)
			return &query.UnsignedPoint{Name: name, Time: r[0].(int64), Tags: tags, Value: v, Aux: aux(r)}
		}}
	case iq.Integer:
		it = &points[query.IntegerPoint]{ctx, groups, stats, func(tags query.Tags, r []any) *query.IntegerPoint {
			v := r[col].(int64)
			return &query.IntegerPoint{Name: name, Time: r[0].(int64), Tags: tags, Value: v, Aux: aux(r)}
		}}
	case iq.Boolean:
		it = &points[query.BooleanPoint]{ctx, groups, stats, func(tags query.Tags, r []any) *query.BooleanPoint {
			v := r[col].(bool)
			return &query.BooleanPoint{Name: name, Time: r[0].(int64), Tags: tags, Value: v, Aux: aux(r)}
		}}
	case iq.String:
		it = &points[query.StringPoint]{ctx, groups, stats, func(tags query.Tags, r []any) *query.StringPoint {
			v := r[col].(string)
			return &query.StringPoint{Name: name, Time: r[0].(int64), Tags: tags, Value: v, Aux: aux(r)}
		}}
	default:
		return nil, fmt.Errorf("unexpected field type")
	}
	return it, nil
}

func ordered(byID map[string]*group, opt query.IteratorOptions) ([]*group, query.IteratorStats) {
	groups := make([]*group, 0, len(byID))
	for _, g := range byID {
		groups = append(groups, g)
	}
	sort.Slice(groups, func(i, j int) bool { return groups[i].tags.ID() < groups[j].tags.ID() })
	groups = groups[min(len(groups), opt.SOffset):]
	if opt.SLimit > 0 && opt.SLimit < len(groups) {
		groups = groups[:opt.SLimit]
	}
	// InfluxDB pages the ascending series index before reversing output.
	if !opt.Ascending {
		slices.Reverse(groups)
	}
	stats := query.IteratorStats{SeriesN: len(groups)}
	for _, g := range groups {
		stats.PointN += len(g.rows)
	}
	return groups, stats
}
