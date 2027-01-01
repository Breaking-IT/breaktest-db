package main

import (
	"fmt"
	"math"
	"sort"
	"strings"

	"github.com/influxdata/influxdb/models"
	iq "github.com/influxdata/influxql"
)

func matchKey(v *iq.ShowTagValuesStatement, k string) bool {
	var match bool
	switch e := v.TagKeyExpr.(type) {
	case *iq.ListLiteral:
		for _, name := range e.Vals {
			if name == k {
				return true
			}
		}
	case *iq.StringLiteral:
		match = e.Val == k
	case *iq.RegexLiteral:
		match = e.Val.MatchString(k)
	}
	return match != (v.Op == iq.NEQ || v.Op == iq.NEQREGEX)
}
func (s *store) values(name, k string, add func(string) error) error {
	if !identifier.MatchString(k) {
		return fmt.Errorf("invalid tag key")
	}
	sql := fmt.Sprintf("SHOW VALUES \"%s\" FROM \"%s\"", k, name)
	for stmt := sql; ; {
		r, err := s.sql(stmt)
		if err != nil {
			return err
		}
		var last string
		for _, row := range r.Rows {
			last = row[0].(string)
			if err := add(last); err != nil {
				return err
			}
		}
		if !r.More {
			return nil
		}
		stmt = sql + " AFTER '" + strings.ReplaceAll(last, "'", "''") + "'"
	}
}
func (s *store) catalog(stmt iq.Statement) ([]*models.Row, error) {
	var db string
	var src iq.Sources
	var cond iq.Expr
	var limit, offset int
	var cols []string
	var order iq.SortFields
	switch v := stmt.(type) {
	case *iq.ShowMeasurementsStatement:
		db, cond, limit, offset, order = v.Database, v.Condition, v.Limit, v.Offset, v.SortFields
		if v.Source != nil {
			src = iq.Sources{v.Source}
		}
		cols = []string{"name"}
	case *iq.ShowTagKeysStatement:
		db, src, cond, limit, offset, order = v.Database, v.Sources, v.Condition, v.Limit, v.Offset, v.SortFields
		cols = []string{"tagKey"}
	case *iq.ShowFieldKeysStatement:
		db, src, limit, offset, order = v.Database, v.Sources, v.Limit, v.Offset, v.SortFields
		cols = []string{"fieldKey", "fieldType"}
	case *iq.ShowTagValuesStatement:
		db, src, cond, limit, offset, order = v.Database, v.Sources, v.Condition, v.Limit, v.Offset, v.SortFields
		cols = []string{"key", "value"}
	case *iq.ShowSeriesStatement:
		db, src, cond, limit, offset, order = v.Database, v.Sources, v.Condition, v.Limit, v.Offset, v.SortFields
		cols = []string{"key"}
	default:
		return nil, fmt.Errorf("expected SELECT or supported SHOW statement")
	}
	if db != "" && db != s.db {
		return nil, fmt.Errorf("database mismatch")
	}
	if len(src) == 0 {
		r, err := s.sql("SHOW TABLES")
		if err != nil {
			return nil, err
		}
		for _, row := range r.Rows {
			src = append(src, &iq.Measurement{Name: row[0].(string)})
		}
	}
	src, err := s.expand(src)
	if err != nil {
		return nil, err
	}
	type pair struct{ a, b string }
	sets := map[string]map[pair]bool{}
	total := 0
	for _, m := range src {
		name := m.(*iq.Measurement).Name
		group := name
		switch stmt.(type) {
		case *iq.ShowMeasurementsStatement:
			group = "measurements"
		case *iq.ShowSeriesStatement:
			group = ""
		}
		if sets[group] == nil {
			sets[group] = map[pair]bool{}
		}
		add := func(a, b string) error {
			key := pair{a, b}
			if !sets[group][key] {
				total++
				if total > maxRows {
					return fmt.Errorf("catalog result too large")
				}
				sets[group][key] = true
			}
			return nil
		}
		if _, ok := stmt.(*iq.ShowMeasurementsStatement); ok && cond == nil {
			if err := add(name, ""); err != nil {
				return nil, err
			}
			continue
		}
		t, err := s.describe(name)
		if err != nil {
			return nil, err
		}
		if t.tick == 0 {
			continue
		}
		if _, ok := stmt.(*iq.ShowFieldKeysStatement); ok {
			for k, typ := range t.fields {
				if err := add(k, typ.String()); err != nil {
					return nil, err
				}
			}
			continue
		}
		if v, ok := stmt.(*iq.ShowTagValuesStatement); ok {
			if pred, ok := t.predicate(cond, true); ok {
				for k := range t.tags {
					if !matchKey(v, k) {
						continue
					}
					if len(pred.conditions) == 0 {
						if err := s.values(name, k, func(value string) error { return add(k, value) }); err != nil {
							return nil, err
						}
					} else {
						if !identifier.MatchString(k) {
							return nil, fmt.Errorf("invalid tag key")
						}
						r, err := s.sql(fmt.Sprintf("SELECT DISTINCT %q FROM %q WHERE %s", k, name, strings.Join(pred.conditions, " AND ")))
						if err != nil {
							return nil, err
						}
						for _, row := range r.Rows {
							if value, ok := row[0].(string); ok {
								if err := add(k, value); err != nil {
									return nil, err
								}
							}
						}
					}
				}
				continue
			}
		}
		if _, ok := stmt.(*iq.ShowTagKeysStatement); ok && cond == nil {
			for k := range t.tags {
				if err := add(k, ""); err != nil {
					return nil, err
				}
			}
			continue
		}
		batch, err := s.read(name, t, 0, math.MaxInt64-1, nil)
		if err != nil {
			return nil, err
		}
		for _, row := range batch.Rows {
			env := map[string]any{"_name": name}
			tags := map[string]string{}
			for k := range t.tags {
				if val, ok := t.value(row, k).(string); ok {
					env[k] = val
					tags[k] = val
				}
			}
			if cond != nil && !iq.EvalBool(cond, env) {
				continue
			}
			switch v := stmt.(type) {
			case *iq.ShowMeasurementsStatement:
				err = add(name, "")
			case *iq.ShowSeriesStatement:
				err = add(string(models.MakeKey([]byte(name), models.NewTags(tags))), "")
			case *iq.ShowTagKeysStatement:
				for k := range tags {
					if err := add(k, ""); err != nil {
						return nil, err
					}
				}
			case *iq.ShowTagValuesStatement:
				for k, value := range tags {
					if matchKey(v, k) {
						if err := add(k, value); err != nil {
							return nil, err
						}
					}
				}
			}
			if err != nil {
				return nil, err
			}
		}
	}
	var out []*models.Row
	for name, set := range sets {
		var keys []pair
		for k := range set {
			keys = append(keys, k)
		}
		sort.Slice(keys, func(i, j int) bool {
			if len(order) > 0 && !order[0].Ascending {
				i, j = j, i
			}
			a, b := keys[i], keys[j]
			return a.a < b.a || a.a == b.a && a.b < b.b
		})
		keys = keys[min(offset, len(keys)):]
		if limit > 0 && len(keys) > limit {
			keys = keys[:limit]
		}
		if len(keys) == 0 {
			continue
		}
		r := &models.Row{Name: name, Columns: cols}
		for _, k := range keys {
			r.Values = append(r.Values, []any{k.a, k.b}[:len(cols)])
		}
		out = append(out, r)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}
