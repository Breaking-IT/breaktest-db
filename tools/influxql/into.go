package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/influxdata/influxdb/models"
	iq "github.com/influxdata/influxql"
)

// One explicit destination and one append per execution. Never retry an
// ambiguous append because dataset writes are not idempotent.
func (t *table) batch(series []*models.Row) ([][]any, error) {
	var batch [][]any
	for _, r := range series {
		used := map[string]bool{}
		base := make([]any, len(t.cols))
		for k, v := range r.Tags {
			idx, ok := t.cols[k]
			if !ok || idx == 0 {
				return nil, fmt.Errorf("target missing tag %q", k)
			}
			base[idx] = v
			used[k] = true
		}
		indexes := make([]int, len(r.Columns))
		for j, k := range r.Columns {
			i, ok := t.cols[k]
			if !ok || used[k] || (i == 0) != (j == 0) {
				return nil, fmt.Errorf("missing or ambiguous destination column %q", k)
			}
			used[k] = true
			indexes[j] = i
		}
		for _, values := range r.Values {
			stamp, ok := values[0].(time.Time)
			if !ok || stamp.UnixNano() < 0 || stamp.UnixNano()%t.tick != 0 {
				return nil, fmt.Errorf("time not representable in destination")
			}
			row := append([]any(nil), base...)
			row[0] = stamp.UnixNano() / t.tick
			present := false
			for j := 1; j < len(values); j++ {
				row[indexes[j]] = values[j]
				present = present || values[j] != nil
			}
			if present {
				batch = append(batch, row)
			}
		}
	}
	return batch, nil
}

func parse(text, db, into string) (iq.Statement, *iq.CreateContinuousQueryStatement, error) {
	if len(text) > 65536 {
		return nil, nil, fmt.Errorf("statement exceeds 64 KiB")
	}
	parsed, err := iq.ParseQuery(text)
	if err != nil {
		return nil, nil, err
	}
	if len(parsed.Statements) != 1 {
		return nil, nil, fmt.Errorf("expected one statement")
	}
	st := parsed.Statements[0]
	cq, _ := st.(*iq.CreateContinuousQueryStatement)
	if cq != nil {
		if cq.Database != db || cq.ResampleEvery != 0 || cq.ResampleFor != 0 || cq.Source.Location != nil {
			return nil, nil, fmt.Errorf("continuous queries require selected database, fixed UTC intervals and no RESAMPLE")
		}
		st = cq.Source
	}
	sel, ok := st.(*iq.SelectStatement)
	if ok {
		if err := validate(sel); err != nil {
			return nil, nil, err
		}
	}
	if ok && sel.Target != nil {
		m := sel.Target.Measurement
		if !identifier.MatchString(into) || m.Name != into || m.Regex != nil || m.Database != "" && m.Database != db || m.RetentionPolicy != "" && m.RetentionPolicy != "autogen" {
			return nil, nil, fmt.Errorf("INTO requires -into with the same destination in the selected database")
		}
		sel.Target = nil
	} else if into != "" || cq != nil {
		return nil, nil, fmt.Errorf("expected SELECT INTO")
	}
	return st, cq, nil
}
func command(base, db, tags, token, into, text string) error {
	st, cq, err := parse(text, db, into)
	if err != nil {
		return err
	}
	if into != "" && (token == "" || token != os.Getenv("BREAKTEST_DB_ADMIN_TOKEN")) {
		return fmt.Errorf("INTO requires admin access")
	}
	run := func(st iq.Statement) error {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		post := remote(ctx, base, token)
		s := store{db: db, tags: map[string]bool{}, sql: func(sql string) (result, error) { return post("/sql", map[string]string{"sql": sql}) }, tables: map[string]*table{}, remaining: maxRows}
		for _, k := range strings.Split(tags, ",") {
			s.tags[strings.TrimSpace(k)] = true
		}
		rows, err := s.execute(ctx, st)
		if err != nil {
			return err
		}
		if into != "" {
			target, err := s.describe(into)
			if err != nil {
				return err
			}
			batch, err := target.batch(rows)
			if err != nil {
				return err
			}
			if len(batch) > 0 {
				if _, err = post("/tables/"+into+"/append", map[string]any{"table": into, "rows": batch}); err != nil {
					return err
				}
			}
			rows = []*models.Row{{Name: "result", Columns: []string{"time", "written"}, Values: [][]any{{time.Unix(0, 0).UTC(), len(batch)}}}}
		}
		return json.NewEncoder(os.Stdout).Encode(map[string]any{"results": []any{map[string]any{"statement_id": 0, "series": rows}}})
	}
	if cq == nil {
		return run(st)
	}
	interval, err := cq.Source.GroupByInterval()
	if err != nil || interval < time.Second {
		return fmt.Errorf("continuous query needs interval >= 1s")
	}
	offset, err := cq.Source.GroupByOffset()
	if err != nil {
		return err
	}
	now := time.Now().UTC().Add(-offset)
	end := now.Add(interval - time.Duration(now.UnixNano()%int64(interval))).Add(offset)
	for {
		time.Sleep(time.Until(end))
		window := cq.Source.Clone()
		if err = window.SetTimeRange(end.Add(-interval), end); err != nil {
			return err
		}
		if err = run(window); err != nil {
			return err
		}
		end = end.Add(interval)
	}
}

func validate(sel *iq.SelectStatement) error {
	var err error
	nodes, calls := 0, 0
	iq.WalkFunc(sel, func(n iq.Node) {
		nodes++
		if call, ok := n.(*iq.Call); ok {
			calls++
			// Reject unbounded window sizes before the upstream engine allocates.
			switch call.Name {
			case "top", "bottom", "sample", "moving_average", "exponential_moving_average", "double_exponential_moving_average", "triple_exponential_moving_average", "relative_strength_index", "triple_exponential_derivative", "kaufmans_efficiency_ratio", "kaufmans_adaptive_moving_average", "chande_momentum_oscillator", "holt_winters", "holt_winters_with_fit":
				for _, arg := range call.Args {
					if size, ok := arg.(*iq.IntegerLiteral); ok && size.Val > maxRows {
						err = fmt.Errorf("function parameter exceeds %d", maxRows)
					}
				}
			}
		}
	})
	if err != nil {
		return err
	}
	if nodes > 1024 || calls > 64 {
		return fmt.Errorf("statement too complex")
	}
	return nil
}
