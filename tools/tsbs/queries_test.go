package main

import (
	"math/rand"
	"testing"
	"time"

	d "github.com/timescale/tsbs/cmd/tsbs_generate_queries/uses/devops"
)

func TestCPUWorkload(t *testing.T) {
	core, err := d.NewCore(start, end, 100)
	if err != nil {
		t.Fatal(err)
	}
	g := generator{core}
	names := map[string]bool{}
	for _, f := range suite {
		rand.Seed(123)
		q := f.make(g).Fill(g.GenerateEmptyQuery()).(*cpuQuery)
		r := q.request
		q.Release()
		if names[f.name] || r.Start < start.UnixNano() || r.End > end.UnixNano() || r.Start >= r.End {
			t.Fatal(f.name, r)
		}
		names[f.name] = true
		switch f.name {
		case "groupby-orderby-limit":
			if r.Start != start.UnixNano() || r.Limit != 5 || r.Order != "desc" || r.Interval != int64(time.Minute) {
				t.Fatal(r)
			}
		case "lastpoint":
			if len(r.Latest) != 1 || r.Latest[0] != "hostname" {
				t.Fatal(r)
			}
		case "high-cpu-1", "high-cpu-all":
			if r.End-r.Start != int64(d.HighCPUDuration) || string(encode(r.Filters[len(r.Filters)-1])) != `["usage_user","gt",90]` {
				t.Fatal(r)
			}
		default:
			if len(r.Aggregates) == 0 || r.Interval <= 0 {
				t.Fatal(r)
			}
		}
	}
	if len(names) != 15 {
		t.Fatal(names)
	}
}
