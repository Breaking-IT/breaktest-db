package main

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/influxdata/influxdb/query"
	iq "github.com/influxdata/influxql"
)

// Grafana table panels commonly request the last value of many nullable
// fields. A single native query returns a separate timestamp per field.
type selector struct{ op, field string }

func selectorList(stmt *iq.SelectStatement, ops ...string) []selector {
	if len(stmt.Sources) != 1 {
		return nil
	}
	if _, ok := stmt.Sources[0].(*iq.Measurement); !ok {
		return nil
	}
	var list []selector
	iq.WalkFunc(stmt.Fields, func(n iq.Node) {
		c, ok := n.(*iq.Call)
		if !ok || len(c.Args) != 1 || !slices.Contains(ops, c.Name) {
			return
		}
		if f, ok := c.Args[0].(*iq.VarRef); ok {
			k := selector{c.Name, f.Val}
			if !slices.Contains(list, k) {
				list = append(list, k)
			}
		}
	})
	return list
}
func (s *store) selectPoints(ctx context.Context, m *iq.Measurement, t *table, call *iq.Call, opt query.IteratorOptions) (query.Iterator, bool, error) {
	if opt.Interval.Duration != 0 || len(opt.Aux) != 0 || len(s.selectors) == 0 {
		return nil, false, nil
	}
	field := call.Args[0].(*iq.VarRef).Val
	index := slices.Index(s.selectors, selector{call.Name, field})
	if index < 0 {
		return nil, false, nil
	}
	pred, ok := t.predicate(opt.Condition, false)
	if !ok {
		return nil, false, nil
	}
	dims := slices.Clone(opt.GetDimensions())
	slices.Sort(dims)
	var terms []string
	for _, key := range dims {
		if _, ok := t.tags[key]; !ok || !identifier.MatchString(key) {
			return nil, false, nil
		}
		terms = append(terms, fmt.Sprintf("%q", key))
	}
	groupBy := ""
	if len(terms) > 0 {
		groupBy = " GROUP BY " + strings.Join(terms, ",")
	}
	for i, v := range s.selectors {
		k := v.field
		if t.fields[k] == iq.Unknown {
			return nil, false, nil
		}
		if col, ok := s.schema[m.Name].Fields[k]; ok {
			k = col
		}
		if !identifier.MatchString(k) {
			return nil, false, nil
		}
		terms = append(terms, fmt.Sprintf("%s(%q) AS val%d", v.op, k, i), fmt.Sprintf("%s_time(%q) AS ts%d", v.op, k, i))
	}
	if len(terms) > 64 {
		return nil, false, nil
	}
	lo, hi := t.bounds(opt.StartTime, opt.EndTime)
	if opt.EndTime < 0 || lo > hi {
		return nil, true, nil
	}
	where := fmt.Sprintf(" WHERE time >= %d AND time <= %d", lo, hi)
	for _, cond := range pred.conditions {
		where += " AND " + cond
	}
	sql := fmt.Sprintf("SELECT %s FROM %q%s%s", strings.Join(terms, ","), m.Name, where, groupBy)
	s.fetch.Lock()
	defer s.fetch.Unlock()
	rows, found := t.data[sql]
	if !found {
		r, err := s.sql(sql)
		if err != nil {
			if strings.Contains(err.Error(), "unsupported operation") {
				return nil, false, nil
			}
			return nil, true, err
		}
		if len(r.Rows) > 10000 {
			return nil, true, fmt.Errorf("too many series")
		}
		rows = r.Rows
		t.data[sql] = rows
	}
	byID := map[string]*group{}
	for _, row := range rows {
		if len(row) != len(terms) {
			return nil, true, fmt.Errorf("unexpected selector response")
		}
		j := len(dims) + index*2
		value := row[j]
		if value == nil {
			continue
		}
		stamp, ok := row[j+1].(json.Number)
		if !ok {
			return nil, true, fmt.Errorf("invalid selector timestamp")
		}
		tick, err := stamp.Int64()
		if err != nil {
			return nil, true, err
		}
		if n, ok := value.(json.Number); ok {
			switch t.fields[field] {
			case iq.Unsigned:
				value, err = strconv.ParseUint(n.String(), 10, 64)
			case iq.Integer:
				value, err = n.Int64()
			case iq.Float:
				value, err = n.Float64()
			}
			if err != nil {
				return nil, true, err
			}
		}
		kv := map[string]string{}
		for i, key := range dims {
			if v, ok := row[i].(string); ok && v != "" {
				kv[key] = v
			}
		}
		tags := query.NewTags(kv)
		if byID[tags.ID()] != nil {
			return nil, false, nil
		}
		byID[tags.ID()] = &group{tags: tags, rows: [][]any{{tick * t.tick, value}}}
	}
	groups, stats := ordered(byID, opt)
	name := m.Name
	if opt.StripName {
		name = ""
	}
	it, err := typedPoints(ctx, name, groups, stats, t.fields[field], 1, func([]any) []any { return nil })
	return it, true, err
}
