package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"

	"github.com/grafana/grafana-plugin-sdk-go/backend"
	"github.com/grafana/grafana-plugin-sdk-go/backend/resource"
)

// Only expose the queryable part of status to Grafana.
type schema struct {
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
	id, ok := strings.CutPrefix(strings.TrimPrefix(r.Path, "/"), "schema/")
	if r.Method != http.MethodGet || !ok || !identifier.MatchString(id) {
		return sender.Send(&backend.CallResourceResponse{Status: http.StatusNotFound})
	}
	s, err := d.schema(ctx, id, false)
	if err != nil {
		return sender.Send(&backend.CallResourceResponse{Status: http.StatusBadRequest, Body: []byte(err.Error())})
	}
	return resource.SendJSON(sender, s)
}
