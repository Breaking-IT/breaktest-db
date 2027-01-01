package main

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/grafana/grafana-plugin-sdk-go/data"
)

func (d *source) table(ctx context.Context, q query, params map[string]any, profile *schema, width int64) (*data.Frame, error) {
	fields := profile.Tables[q.Table]
	timeType := fields[0].Type
	if q.Mode == "rollup" {
		if q.IntervalMsOverride <= 0 {
			return nil, fmt.Errorf("choose a stored rollup interval")
		}
		params["interval"] = width
		spec, ok := profile.Legacy[q.Table]
		if !ok {
			return nil, fmt.Errorf("table has no per-dimension rollup")
		}
		fields = []column{
			fields[0], {Name: spec.Dimension, Type: "text"}, {Name: "count", Type: "int64"},
			{Name: "sum", Type: "float64"}, {Name: "min", Type: "float64"},
			{Name: "max", Type: "float64"}, {Name: "avg", Type: "float64"},
		}
	} else {
		if len(q.Columns) > 0 {
			params["columns"] = q.Columns
			byName := map[string]column{}
			for _, col := range fields {
				byName[col.Name] = col
			}
			fields = make([]column, len(q.Columns))
			for i, name := range q.Columns {
				col, exists := byName[name]
				if !exists {
					return nil, fmt.Errorf("unknown column %q", name)
				}
				fields[i] = col
			}
		}
		if len(q.OrderBy) > 0 {
			params["order_by"] = q.OrderBy
		}
		if q.Limit != nil {
			params["limit"] = *q.Limit
		}
		if q.Offset != nil {
			params["offset"] = *q.Offset
		}
	}
	// Decode columns separately so tagged integers, nulls and text survive
	// a table read. A projected result can omit time or move it to any position.
	var raw struct {
		Columns []string
		Data    []json.RawMessage
	}
	m, err := d.post(ctx, q.Dataset, "query", params, q.DisableCompression, &raw)
	if err != nil {
		return nil, err
	}
	m.TimeType = timeType
	if len(raw.Columns) != len(fields) || len(raw.Data) != len(fields) {
		return nil, fmt.Errorf("invalid table shape")
	}
	f := data.NewFrame(q.Table)
	f.Meta = &data.FrameMeta{Type: data.FrameTypeTable, Custom: m}
	for i, col := range fields {
		if raw.Columns[i] != col.Name {
			return nil, fmt.Errorf("unexpected column %q", raw.Columns[i])
		}
		var field *data.Field
		switch col.Type {
		case "timestamp_s", "timestamp_ms", "timestamp_us", "timestamp_ns":
			var ts []int64
			if err := json.Unmarshal(raw.Data[i], &ts); err != nil {
				return nil, err
			}
			times := make([]time.Time, len(ts))
			for j, t := range ts {
				times[j] = instant(t, ticksPerSecond[col.Type])
			}
			field = data.NewField("Time", nil, times)
		case "int16", "int32", "int64":
			field, err = decodeColumn[int64](col.Name, raw.Data[i])
		case "uint32", "uint64":
			field, err = decodeColumn[uint64](col.Name, raw.Data[i])
		case "float32", "float64":
			field, err = decodeColumn[float64](col.Name, raw.Data[i])
		case "boolean":
			field, err = decodeColumn[bool](col.Name, raw.Data[i])
		case "json":
			field, err = decodeColumn[json.RawMessage](col.Name, raw.Data[i])
		default:
			field, err = decodeColumn[string](col.Name, raw.Data[i])
		}
		if err != nil {
			return nil, err
		}
		if i > 0 && field.Len() != f.Fields[0].Len() {
			return nil, fmt.Errorf("inconsistent table column length")
		}
		f.Fields = append(f.Fields, field)
	}
	return f, nil
}

func decodeColumn[T any](name string, raw json.RawMessage) (*data.Field, error) {
	var values []*T
	if err := json.Unmarshal(raw, &values); err != nil {
		return nil, err
	}
	return data.NewField(name, nil, values), nil
}
