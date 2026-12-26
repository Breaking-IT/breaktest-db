package main

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"regexp"
	"slices"
	"strings"

	"github.com/grafana/grafana-plugin-sdk-go/data"
)

var runID = regexp.MustCompile("^[a-zA-Z0-9_-]{1,64}$")

const runEpochUs = int64(946684800000000)

func (d *source) runQuery(ctx context.Context, id string, body any, dest any) (stats, error) {
	if d.runToken != "" && runID.MatchString(id) {
		for _, allowed := range strings.Split(d.cfg.Runs, ",") {
			if strings.TrimSpace(allowed) == id {
				return d.request(ctx, "/runs/"+id+"/query", d.runToken, body, true, dest)
			}
		}
	}
	return stats{}, fmt.Errorf("run is not configured")
}

func (d *source) runTags(ctx context.Context, id string) (map[string][]string, error) {
	return d.filteredRunTags(ctx, id, nil)
}

func (d *source) filteredRunTags(ctx context.Context, id string, filters selections) (map[string][]string, error) {
	body := map[string]any{"table": "tags"}
	if len(filters) > 0 {
		body["tag_filters"] = filters
	}
	var response struct{ Tags map[string][]string }
	_, err := d.runQuery(ctx, id, body, &response)
	return response.Tags, err
}

func (d *source) runFrame(ctx context.Context, q query, start, end, step int64) (*data.Frame, error) {
	if end*1000 <= runEpochUs || start >= end {
		return nil, nil
	}
	body := map[string]any{"table": "requests_by_tag", "start_us": max(0, start*1000-runEpochUs), "end_us": end*1000 - runEpochUs, "bucket_us": step * 1000}
	if len(q.GroupBy) > 0 {
		body["group_by"] = q.GroupBy
	}
	if len(q.TagFilters) > 0 {
		body["tag_filters"] = q.TagFilters
	}
	var reply struct {
		Columns  []string
		Rows     [][]any
		Coverage json.RawMessage
		Rollup   *bool
	}
	m, err := d.runQuery(ctx, q.Run, body, &reply)
	if err != nil {
		return nil, err
	}
	m.TimeType = "timestamp_us"
	m.Coverage, m.Rollup = reply.Coverage, reply.Rollup
	first := 1 + len(q.GroupBy)
	if len(reply.Columns) <= first {
		return nil, fmt.Errorf("missing run measures")
	}
	measures := reply.Columns[first:]
	if len(q.Fields) == 0 {
		q.Fields = measures
	}
	indices := make([]int, len(q.Fields))
	for i, field := range q.Fields {
		j := slices.Index(measures, field)
		if j < 0 {
			return nil, fmt.Errorf("unknown run measure %s", field)
		}
		indices[i] = first + j
	}
	if len(indices) > len(measures) {
		return nil, fmt.Errorf("too many run measures")
	}
	// Convert the sparse PG-epoch rows to the same checked frame used by datasets.
	c := columns{Values: make([][]*float64, len(indices))}
	groups := map[string]int{}
	var previous int64 = -1
	for _, row := range reply.Rows {
		if len(row) != len(reply.Columns) {
			return nil, fmt.Errorf("invalid run row")
		}
		raw, ok := row[0].(json.Number)
		if !ok {
			return nil, fmt.Errorf("missing run timestamp")
		}
		ts, err := raw.Int64()
		if err != nil || ts < 0 || ts < previous || ts > math.MaxInt64-runEpochUs {
			return nil, fmt.Errorf("invalid run timestamp")
		}
		if ts != previous {
			c.Times = append(c.Times, ts+runEpochUs)
			c.Offsets = append(c.Offsets, len(c.GroupIDs))
			previous = ts
		}
		key, _ := json.Marshal(row[1:first])
		id, ok := groups[string(key)]
		if !ok {
			id = len(groups)
			groups[string(key)] = id
			c.Groups = append(c.Groups, row[1:first])
		}
		c.GroupIDs = append(c.GroupIDs, id)
		for i, j := range indices {
			var v *float64
			if row[j] != nil {
				n, ok := row[j].(json.Number)
				if !ok {
					return nil, fmt.Errorf("invalid run measure")
				}
				x, err := n.Float64()
				if err != nil {
					return nil, err
				}
				v = &x
			}
			c.Values[i] = append(c.Values[i], v)
		}
	}
	c.Offsets = append(c.Offsets, len(c.GroupIDs))
	return q.frame(c, m)
}
