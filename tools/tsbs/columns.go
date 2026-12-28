package main

import (
	"bytes"
	"encoding/json"
	"slices"
)

// Every value, including dictionary entries, stays a JSON number or string.
// Reject truncated columns and out-of-range references before verification.
func decodeColumns(body []byte, columns []string) []row {
	var result struct {
		Columns []string
		Data    [][]any
		Codes   [][]byte
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	check(dec.Decode(&result))
	if !slices.Equal(result.Columns, columns) || len(result.Data) != len(columns) || len(result.Codes) != len(columns) {
		panic("bad dictionary response")
	}
	var rows []row
	for c, data := range result.Data {
		codes := result.Codes[c]
		n := len(data)
		if codes != nil {
			n = len(codes)
		}
		if c == 0 {
			rows = make([]row, n)
			cells := make([]any, n*len(columns))
			for i := range rows {
				rows[i] = cells[:len(columns):len(columns)]
				cells = cells[len(columns):]
			}
		}
		if n != len(rows) {
			panic("mismatched column lengths")
		}
		for i, r := range rows {
			j := i
			if codes != nil {
				j = int(codes[i])
			}
			if j >= len(data) {
				panic("invalid dictionary reference")
			}
			r[c] = data[j]
		}
	}
	return rows
}
