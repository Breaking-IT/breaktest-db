package main

import (
	"errors"
	"fmt"
	"os"
	"regexp"
	"slices"
	"strings"

	"github.com/influxdata/influxdb/models"
)

type copyReport struct {
	Source, Destination, Precision string
	Policies                       []copyPolicy
	Tables                         []*copyTable
	ContinuousQueries              map[string]string
	Warnings                       []string
	Rows                           int
	Complete                       bool
}
type copyPolicy struct {
	Name, Duration string
	Default        bool
}
type copyColumn struct {
	Name, Column, Type string
}
type copyTable struct {
	Policy, Measurement, Table string
	Tags, Fields               []copyColumn
	Rows                       int
	tagIndex, fieldIndex       map[string]int
}

var invalidCopyName = regexp.MustCompile("[^a-z0-9_]")

func physicalName(name string, used map[string]bool) string {
	base := invalidCopyName.ReplaceAllString(strings.ToLower(name), "_")
	if base == "" {
		base = "_"
	}
	base = base[:min(64, len(base))]
	n := base
	for i := 2; used[n]; i++ {
		suffix := fmt.Sprintf("_%d", i)
		n = base[:min(len(base), 64-len(suffix))] + suffix
	}
	used[n] = true
	return n
}

func (t *copyTable) ddl(precision string) string {
	cols := []string{"time timestamp_" + precision}
	for _, group := range [][]copyColumn{t.Tags, t.Fields} {
		for _, c := range group {
			cols = append(cols, fmt.Sprintf("%q %s", c.Column, c.Type))
		}
	}
	return fmt.Sprintf("CREATE TABLE %q (%s)", t.Table, strings.Join(cols, ","))
}

func (t *copyTable) gateway() mapping {
	m := mapping{Tags: []string{}, Fields: map[string]string{}}
	for _, c := range t.Tags {
		m.Tags = append(m.Tags, c.Column)
	}
	for _, c := range t.Fields {
		// Ambiguous logical names stay accessible by their physical column.
		if c.Name != c.Column && c.Name != "time" && !slices.Contains(m.Tags, c.Name) {
			m.Fields[c.Name] = c.Column
		}
	}
	return m
}

func (s influxSource) inspect(target, precision string) (*copyReport, error) {
	plan := &copyReport{Source: s.database, Destination: target, Precision: precision, ContinuousQueries: map[string]string{}}
	warn := func(msg string) { plan.Warnings = append(plan.Warnings, msg); fmt.Fprintln(os.Stderr, "Warning:", msg) }
	if precision == "ms" {
		warn("Times will be truncated to milliseconds. Points sharing a timestamp are kept separately.")
	}
	err := s.query("SHOW RETENTION POLICIES", func(r *models.Row) error {
		for _, v := range r.Values {
			if len(v) < 5 {
				return errors.New("invalid retention policy metadata")
			}
			name, _ := v[0].(string)
			duration, _ := v[1].(string)
			def, ok := v[4].(bool)
			if name == "" || !ok {
				return errors.New("invalid retention policy")
			}
			plan.Policies = append(plan.Policies, copyPolicy{name, duration, def})
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if len(plan.Policies) == 0 {
		return nil, errors.New("source has no retention policies")
	}
	if len(plan.Policies) > 1 || plan.Policies[0].Duration != "0s" {
		warn("Retention policies are copied separately. Expiration is not enabled.")
	}
	err = s.query("SHOW CONTINUOUS QUERIES", func(r *models.Row) error {
		if r.Name != s.database {
			return nil
		}
		for _, v := range r.Values {
			if len(v) != 2 {
				return errors.New("invalid continuous query metadata")
			}
			name, ok := v[0].(string)
			q, valid := v[1].(string)
			if !ok || !valid {
				return errors.New("invalid continuous query definition")
			}
			plan.ContinuousQueries[name] = q
		}
		return nil
	})
	if err != nil {
		warn("Could not inspect continuous queries. Check source permissions and review definitions separately.")
	} else if len(plan.ContinuousQueries) > 0 {
		warn("Continuous queries are recorded for review only. Existing output points are copied without scheduling jobs.")
	}
	types := map[string]string{"integer": "int64", "unsigned": "uint64", "float": "float64", "string": "text", "boolean": "boolean"}
	fields := map[string]map[string]string{}
	tags := map[string]map[string]string{}
	for _, q := range []string{"SHOW FIELD KEYS", "SHOW TAG KEYS"} {
		err = s.query(q, func(r *models.Row) error {
			dst := fields
			if q == "SHOW TAG KEYS" {
				dst = tags
			}
			if dst[r.Name] == nil {
				dst[r.Name] = map[string]string{}
			}
			for _, v := range r.Values {
				if len(v) < 1 {
					return errors.New("invalid key metadata")
				}
				k, ok := v[0].(string)
				if !ok {
					return errors.New("invalid column name")
				}
				kind := "text"
				if q == "SHOW FIELD KEYS" {
					if len(v) != 2 {
						return errors.New("missing field type")
					}
					kind = types[fmt.Sprint(v[1])]
					if kind == "" {
						return fmt.Errorf("unsupported type for %q.%q", r.Name, k)
					}
					if prev := dst[r.Name][k]; prev != "" && prev != kind {
						return fmt.Errorf("conflicting field types for %q.%q", r.Name, k)
					}
				}
				dst[r.Name][k] = kind
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	if len(fields) == 0 {
		return nil, errors.New("no readable measurements in source database")
	}
	names := make([]string, 0, len(fields))
	for name := range fields {
		names = append(names, name)
	}
	slices.Sort(names)
	// Prefer the original name in the default retention policy.
	slices.SortStableFunc(plan.Policies, func(a, b copyPolicy) int {
		if a.Default == b.Default {
			return 0
		}
		if a.Default {
			return -1
		}
		return 1
	})
	tables := map[string]bool{}
	for _, rp := range plan.Policies {
		for _, name := range names {
			if len(fields[name])+len(tags[name]) > 63 {
				return nil, fmt.Errorf("%q exceeds 63 tags and fields", name)
			}
			physical := name
			if !rp.Default {
				physical = rp.Name + "__" + name
			}
			t := &copyTable{Policy: rp.Name, Measurement: name, Table: physicalName(physical, tables), tagIndex: map[string]int{}, fieldIndex: map[string]int{}}
			used := map[string]bool{"time": true}
			columns := func(keys map[string]string, index map[string]int, offset int) []copyColumn {
				var names []string
				for k := range keys {
					names = append(names, k)
				}
				slices.Sort(names)
				var cols []copyColumn
				for _, k := range names {
					index[k] = offset + len(cols)
					cols = append(cols, copyColumn{k, physicalName(k, used), keys[k]})
				}
				return cols
			}
			t.Tags = columns(tags[name], t.tagIndex, 1)
			t.Fields = columns(fields[name], t.fieldIndex, 1+len(t.Tags))
			plan.Tables = append(plan.Tables, t)
		}
	}
	return plan, nil
}
