package main

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
)

// Grafana stores a scalar for old dashboards and a list for multi-select.
// Reject operators and untyped values before building the scoped DB request.
type choices []string

func (c *choices) UnmarshalJSON(raw []byte) error {
	var single string
	if len(raw) > 0 && raw[0] == '"' && json.Unmarshal(raw, &single) == nil {
		*c = choices{single}
		return nil
	}
	var list []*string
	if json.Unmarshal(raw, &list) != nil || len(list) == 0 {
		return fmt.Errorf("expected a tag string or nonempty string list")
	}
	*c = make(choices, len(list))
	for i, v := range list {
		if v == nil {
			return fmt.Errorf("null tag value")
		}
		(*c)[i] = *v
	}
	return nil
}
func (c choices) MarshalJSON() ([]byte, error) {
	if len(c) == 1 {
		return json.Marshal(c[0])
	}
	return json.Marshal([]string(c))
}

type selections map[string]choices

// Tag variables return text. Restore numeric and boolean dataset dimensions
// here, without rounding large counters through a JavaScript number.
func (s selections) datasetFilters(cols []column) ([]any, error) {
	out := make([]any, 0, len(s))
	for name, options := range s {
		kind := ""
		for _, col := range cols {
			if col.Name == name {
				kind = col.Type
				break
			}
		}
		if kind == "" || name == "time" {
			return nil, fmt.Errorf("unknown filter column")
		}
		values := make([]any, 0, len(options))
		for _, v := range options {
			value, err := dimensionValue(kind, v)
			if err != nil {
				return nil, err
			}
			values = append(values, value)
		}
		out = append(out, []any{"tag." + name, "in", values})
	}
	return out, nil
}

func typedDimension(kind string) bool {
	return kind == "boolean" || strings.HasPrefix(kind, "int") || strings.HasPrefix(kind, "uint")
}

func dimensionValue(kind, v string) (any, error) {
	switch {
	case strings.HasPrefix(kind, "int"):
		return strconv.ParseInt(v, 10, 64)
	case strings.HasPrefix(kind, "uint"):
		return strconv.ParseUint(v, 10, 64)
	case kind == "boolean":
		if v != "true" && v != "false" {
			return nil, fmt.Errorf("invalid boolean filter")
		}
		return v == "true", nil
	default:
		return v, nil
	}
}

// Dataset list filters can mix numeric literals with variables whose values
// Grafana supplied as strings. Convert only those strings. Keep the original
// JSON for literal values so uint64 values are never rounded.
func restoreLists(filters []json.RawMessage, cols []column) error {
	for i, raw := range filters {
		var tuple []json.RawMessage
		var name, op string
		if json.Unmarshal(raw, &tuple) != nil || len(tuple) != 3 || json.Unmarshal(tuple[0], &name) != nil || json.Unmarshal(tuple[1], &op) != nil || (op != "in" && op != "not_in") {
			continue
		}
		for _, col := range cols {
			if col.Name != strings.TrimPrefix(name, "tag.") || !typedDimension(col.Type) {
				continue
			}
			var data []json.RawMessage
			if json.Unmarshal(tuple[2], &data) != nil {
				continue
			}
			for j, item := range data {
				if len(item) == 0 || item[0] != '"' {
					continue
				}
				var str string
				if err := json.Unmarshal(item, &str); err != nil {
					return err
				}
				converted, err := dimensionValue(col.Type, str)
				if err != nil {
					return err
				}
				data[j], err = json.Marshal(converted)
				if err != nil {
					return err
				}
			}
			tuple[2], _ = json.Marshal(data)
			filters[i], _ = json.Marshal(tuple)
			break
		}
	}
	return nil
}
