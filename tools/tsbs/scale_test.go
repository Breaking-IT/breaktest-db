package main

import (
	"encoding/json"
	"fmt"
	"testing"
)

// Four ticks, two hosts. Page boundaries may fall between samples.
func TestPageVerification(t *testing.T) {
	ref := reference{tags: [][]any{{"host_0"}, {"host_1"}}, values: make([][10]byte, 8)}
	for i := range ref.values {
		ref.values[i][0] = byte(91 + i)
	}
	tick := func(i int) int64 { return start.UnixNano() + int64(i)*int64(step) }
	point := func(i int) row {
		r := row{json.Number(fmt.Sprint(tick(i / 2))), fmt.Sprintf("host_%d", i%2)}
		for _, v := range ref.values[i] {
			r = append(r, json.Number(fmt.Sprint(v)))
		}
		return r
	}
	r := request{Start: tick(0) + 1, End: tick(2)}
	ref.verify("high-cpu-all", r, []row{point(3), point(2)})
	r.Start = tick(2)
	r.End = tick(3) + 1
	ref.verify("high-cpu-all", r, []row{point(4), point(5), point(6), point(7)})
	for name, rows := range map[string][]row{
		"missing":   {point(4), point(5), point(6)},
		"duplicate": {point(4), point(5), point(6), point(6)},
		"prior":     {point(3), point(5), point(6), point(7)},
	} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Fatal("incorrect page accepted")
				}
			}()
			ref.verify("high-cpu-all", r, rows)
		})
	}
}
