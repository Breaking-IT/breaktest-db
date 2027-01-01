package main

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/influxdata/influxdb/models"
	"github.com/influxdata/influxdb/query"
	iq "github.com/influxdata/influxql"
)

// After InfluxQL preparation (including schema and bucket limits), an
// aligned, unfilled reduction over one measurement already has its final
// values. Keep those fields together instead of splitting the scan into
// point iterators and merging them back through the expression cursor.
func (s *store) directBuckets(ctx context.Context, stmt *iq.SelectStatement) ([]*models.Row, bool, error) {
	if s.native == nil || stmt.Fill != iq.NoFill || len(s.reductions) == 0 ||
		len(s.reductions) != len(stmt.Fields) || stmt.Limit != 0 || stmt.Offset != 0 || stmt.SLimit != 0 || stmt.SOffset != 0 ||
		stmt.Location != nil || stmt.OmitTime || stmt.StripName || stmt.EmitName != "" || stmt.Dedupe || !stmt.TimeAscending() {
		return nil, false, nil
	}
	m, ok := stmt.Sources[0].(*iq.Measurement)
	if !ok {
		return nil, false, nil
	}
	t := s.tables[m.Name]
	if t == nil || t.tick == 0 {
		return nil, false, nil
	}
	var dims []string
	var interval time.Duration
	for _, d := range stmt.Dimensions {
		switch v := d.Expr.(type) {
		case *iq.VarRef:
			if len(dims) != 0 || v.Type != iq.Unknown && v.Type != iq.Tag {
				return nil, false, nil
			}
			dims = append(dims, v.Val)
		case *iq.Call:
			if v.Name != "time" || len(v.Args) != 1 {
				return nil, false, nil
			}
			dur, ok := v.Args[0].(*iq.DurationLiteral)
			if !ok {
				return nil, false, nil
			}
			interval = dur.Val
		default:
			return nil, false, nil
		}
	}
	if interval <= 0 {
		return nil, false, nil
	}
	// Leave relative time and all expression rewrites to the usual cursor.
	cond, tr, err := iq.ConditionExpr(stmt.Condition, nil)
	if err != nil || tr.Min.IsZero() || tr.Max.IsZero() {
		return nil, false, nil
	}
	opt := query.IteratorOptions{
		StartTime: tr.MinTimeNano(), EndTime: tr.MaxTimeNano(), Condition: cond,
		Ascending: true, Interval: query.Interval{Duration: interval},
	}
	keys := 1 + len(dims)
	plans := make([]reductionPlan, len(stmt.Fields))
	for i, f := range stmt.Fields {
		c, ok := f.Expr.(*iq.Call)
		if !ok || len(c.Args) != 1 {
			return nil, false, nil
		}
		ref, ok := c.Args[0].(*iq.VarRef)
		if !ok || ref.Type != iq.Unknown || s.reductions[i] != (selector{c.Name, ref.Val}) {
			return nil, false, nil
		}
		plan, ok := s.reductionPlan(m.Name, t, s.reductions[i], keys, s.reductions, true)
		if !ok || len(plans) > 1 && !plan.shared {
			return nil, false, nil
		}
		plans[i] = plan
	}
	sql, ok := reductionSQL(m.Name, t, opt, plans[0], dims)
	if !ok || sql == "" {
		return nil, ok, nil
	}
	rows, err := s.reductionRows(t, sql, plans[0], keys, true)
	if err != nil {
		if plans[0].shared && strings.Contains(err.Error(), "narrow dataset aggregation") {
			return nil, false, nil
		}
		return nil, true, err
	}
	cols := stmt.ColumnNames()
	byTag := make(map[string]*models.Row)
	var series []*models.Row
	cells := 0
	// This statement consumes the entire reduction in one pass. Take
	// ownership before reusing input rows so no iterator can see edits.
	if len(dims) > 0 {
		for _, r := range rows {
			if r[1] != nil {
				if tag, ok := r[1].(string); !ok || tag == "" {
					return nil, false, nil
				}
			}
		}
	}
	delete(t.data, sql)
	// Projection order may differ from the deduplicated SQL terms.
	// Stage a single row before overwriting any of its inputs.
	values := make([]any, len(cols))
	for i, r := range rows {
		if i%1024 == 0 && ctx.Err() != nil {
			return nil, true, ctx.Err()
		}
		tag := ""
		if len(dims) > 0 && r[1] != nil {
			tag = r[1].(string)
		}
		clear(values)
		anyValue := false
		for j, plan := range plans {
			v := r[keys+plan.value]
			var n int64
			if plan.count >= 0 {
				n, ok = r[keys+plan.count].(int64)
				if !ok {
					return nil, true, fmt.Errorf("missing reduction count")
				}
				if n == 0 {
					continue
				}
			} else if v == nil {
				continue
			}
			if v == nil {
				return nil, true, fmt.Errorf("missing reduction value")
			}
			if s.reductions[j].op == "mean" && n > 1<<32-1 {
				return nil, true, fmt.Errorf("mean sample count exceeds shard capacity")
			}
			if x, ok := v.(float64); ok && (math.IsInf(x, 0) || math.IsNaN(x)) {
				return nil, true, fmt.Errorf("non-finite reduction")
			}
			values[j+1] = v
			anyValue = true
		}
		if !anyValue {
			continue
		}
		cells += len(cols)
		if cells > 500000 {
			return nil, true, fmt.Errorf("output too large")
		}
		stamp := r[0].(int64)
		if s.epochScale == 1 {
			values[0] = r[0]
		} else if s.epochScale != 0 {
			values[0] = stamp / s.epochScale
		} else {
			values[0] = time.Unix(0, stamp).UTC()
		}
		group := byTag[tag]
		if group == nil {
			if len(series) >= 10000 {
				return nil, true, fmt.Errorf("too many series")
			}
			group = &models.Row{Name: m.Name, Columns: cols}
			// InfluxQL emits an empty value for a missing GROUP BY tag.
			if len(dims) != 0 {
				group.Tags = map[string]string{dims[0]: tag}
			}
			series = append(series, group)
			byTag[tag] = group
		}
		if len(r) >= len(cols) {
			copy(r, values)
			clear(r[len(cols):])
			group.Values = append(group.Values, r[:len(cols):len(cols)])
		} else {
			group.Values = append(group.Values, slices.Clone(values))
		}
	}
	if len(dims) > 0 {
		key := dims[0]
		slices.SortFunc(series, func(a, b *models.Row) int { return strings.Compare(a.Tags[key], b.Tags[key]) })
	}
	s.numericBuckets = s.epochScale != 0
	return series, true, nil
}
