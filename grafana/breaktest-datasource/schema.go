package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"

	"github.com/grafana/grafana-plugin-sdk-go/backend"
	"github.com/grafana/grafana-plugin-sdk-go/backend/resource"
)

// Only expose the queryable part of status to Grafana.
type schema struct {
	Tags    map[string][]string `json:"tags,omitempty"`
	Tables  map[string][]column `json:"tables"`
	Grouped map[string]summary  `json:"grouped_rollups,omitempty"`
	Global  map[string]summary  `json:"aggregate_rollups,omitempty"`
	Legacy  map[string]summary  `json:"rollups,omitempty"`
}
type summary struct {
	Dimensions  []string `json:"dimensions,omitempty"`
	Fields      []string `json:"fields,omitempty"`
	Dimension   string   `json:"dimension,omitempty"`
	Field       string   `json:"field,omitempty"`
	Intervals   []int64  `json:"intervals,omitempty"`
	IntervalsUS []int64  `json:"intervals_us,omitempty"`
	Origin      int64    `json:"origin,omitempty"`
}
type column struct {
	Name     string `json:"name"`
	Type     string `json:"type"`
	Nullable bool   `json:"nullable"`
}

func (c *column) UnmarshalJSON(raw []byte) error {
	tuple := []any{&c.Name, &c.Type, &c.Nullable}
	if err := json.Unmarshal(raw, &tuple); err != nil || len(tuple) != 3 || c.Name == "" || c.Type == "" {
		return fmt.Errorf("invalid dataset column")
	}
	return nil
}

// Dataset columns and rollups are fixed when the dataset is created. Share
// the status read across panels, but always recheck the DB on Save & test.
func (d *source) schema(ctx context.Context, id string, refresh bool) (*schema, error) {
	if cached, ok := d.schemas.Load(id); ok && !refresh {
		return cached.(*schema), nil
	}
	var result struct{ Profile schema }
	if _, err := d.post(ctx, id, "status", struct{}{}, true, &result); err != nil {
		return nil, err
	}
	if len(result.Profile.Tables) == 0 {
		return nil, fmt.Errorf("missing dataset tables")
	}
	for name, fields := range result.Profile.Tables {
		if len(fields) < 2 || fields[0].Name != "time" || ticksPerSecond[fields[0].Type] == 0 {
			return nil, fmt.Errorf("invalid time column for %s", name)
		}
	}
	d.schemas.Store(id, &result.Profile)
	return &result.Profile, nil
}

func (d *source) CallResource(ctx context.Context, r *backend.CallResourceRequest, sender backend.CallResourceResponseSender) error {
	path := strings.TrimPrefix(r.Path, "/")
	var filters selections
	tagRoute := strings.HasPrefix(path, "run-tags/") || strings.HasPrefix(path, "tag-values/")
	if tagRoute && r.Method == http.MethodPost {
		if len(r.Body) > 1<<20 || json.Unmarshal(r.Body, &filters) != nil || len(filters) == 0 || len(filters) > 64 {
			return sender.Send(&backend.CallResourceResponse{Status: http.StatusBadRequest, Body: []byte("invalid parent tag selections")})
		}
	}
	if id, ok := strings.CutPrefix(path, "run-tags/"); ok && (r.Method == http.MethodGet || len(filters) > 0) {
		tags, err := d.filteredRunTags(ctx, id, filters)
		if err != nil {
			return sender.Send(&backend.CallResourceResponse{Status: http.StatusBadRequest, Body: []byte(err.Error())})
		}
		return resource.SendJSON(sender, tags)
	}
	if (r.Method == http.MethodGet || len(filters) > 0) && strings.HasPrefix(path, "tag-values/") {
		values, err := d.filteredTagValues(ctx, strings.Split(path, "/"), filters)
		if err != nil {
			return sender.Send(&backend.CallResourceResponse{Status: http.StatusBadRequest, Body: []byte(err.Error())})
		}
		return resource.SendJSON(sender, values)
	}
	id, ok := strings.CutPrefix(path, "schema/")
	if r.Method != http.MethodGet || !ok || !identifier.MatchString(id) {
		return sender.Send(&backend.CallResourceResponse{Status: http.StatusNotFound})
	}
	s, err := d.schema(ctx, id, false)
	if err != nil {
		return sender.Send(&backend.CallResourceResponse{Status: http.StatusBadRequest, Body: []byte(err.Error())})
	}
	return resource.SendJSON(sender, s)
}

// Resolve the dashboard range using the table clock on the backend, preserving
// nanosecond precision and integer labels above Number.MAX_SAFE_INTEGER.
func (d *source) tagValues(ctx context.Context, parts []string) ([]string, error) {
	return d.filteredTagValues(ctx, parts, nil)
}

func (d *source) filteredTagValues(ctx context.Context, parts []string, filters selections) ([]string, error) {
	if len(parts) != 6 || !identifier.MatchString(parts[1]) || !identifier.MatchString(parts[2]) || !identifier.MatchString(parts[3]) {
		return nil, fmt.Errorf("expected tag-values/dataset/table/tag/fromMs/toMs")
	}
	id, table, tag := parts[1], parts[2], parts[3]
	start, e1 := strconv.ParseInt(parts[4], 10, 64)
	end, e2 := strconv.ParseInt(parts[5], 10, 64)
	if e1 != nil || e2 != nil || start < 0 || end < start || end > 253402300799999 {
		return nil, fmt.Errorf("invalid tag range")
	}
	s, err := d.schema(ctx, id, false)
	if err != nil {
		return nil, err
	}
	cols := s.Tables[table]
	if len(cols) == 0 {
		return nil, fmt.Errorf("unknown tag table")
	}
	lo, hi, _, err := bounds(start, end, 1, ticksPerSecond[cols[0].Type])
	if err != nil {
		return nil, err
	}
	if lo >= hi {
		return []string{}, nil
	}
	var data struct{ Values []any }
	body := map[string]any{"table": table, "tag": tag, "start": lo, "end": hi}
	if len(filters) > 0 {
		where, err := filters.datasetFilters(cols)
		if err != nil {
			return nil, err
		}
		body["filters"] = where
	}
	if _, err := d.post(ctx, id, "tags", body, false, &data); err != nil {
		return nil, err
	}
	labels := make([]string, len(data.Values))
	for i, value := range data.Values {
		labels[i] = fmt.Sprint(value)
	}
	return labels, nil
}
