package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/influxdata/influxdb/models"
)

func TestDirectBuckets(t *testing.T) {
	s := fixture(t)
	s.epochScale = 1000000
	reads := 0
	s.native = func(sql string, _ []uint32, raw bool) (result, error) {
		reads++
		if !raw {
			return result{}, fmt.Errorf("expected typed result")
		}
		return result{Rows: [][]any{
			{int64(0), "b", int64(1), float64(1), nil},
			{int64(0), "a", int64(0), nil, int64(9007199254740993)},
			{int64(1000), "b", int64(1), float64(0), int64(0)},
			{int64(2000), "a", int64(0), nil, nil},
		}}, nil
	}
	st, _, err := parse("SELECT mean(v) AS x,sum(n) AS y FROM cpu WHERE time>=0 AND time<3000000000 GROUP BY time(1s),host fill(none)", "demo", "")
	if err != nil {
		t.Fatal(err)
	}
	rows, err := s.execute(context.Background(), st)
	if err != nil || reads != 1 || len(rows) != 2 || rows[0].Tags["host"] != "a" || fmt.Sprint(rows[0].Columns) != "[time x y]" || fmt.Sprint(rows[0].Values) != "[[0 <nil> 9007199254740993]]" || fmt.Sprint(rows[1].Values) != "[[0 1 <nil>] [1000 0 0]]" {
		t.Fatalf("rows=%+v reads=%d err=%v", rows, reads, err)
	}
}

func TestBucketJSONMatchesEncoder(t *testing.T) {
	series := []*models.Row{
		{Name: "cpu<&>", Tags: map[string]string{"host": "a\n\"b"}, Columns: []string{"time", "v", "n"}},
		{Name: "cpu<&>", Columns: []string{"time", "v", "n"}, Values: [][]any{{int64(0), nil, int64(-123)}}},
	}
	floats := []float64{math.SmallestNonzeroFloat64, math.MaxFloat64, -1e-7, 1e-6, 1e20, 1e21, math.Copysign(0, -1), -13.25}
	for i := range 5000 {
		series[0].Values = append(series[0].Values, []any{int64(1793664000000000000 + i), floats[i%len(floats)], int64(math.MinInt64)})
	}
	var got, want bytes.Buffer
	writeBuckets(&got, series)
	if err := json.NewEncoder(&want).Encode(map[string]any{"results": []response{{Series: series}}}); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got.Bytes(), want.Bytes()) {
		t.Fatal("numeric bucket response differs from encoding/json")
	}
}

func TestDirectBucketMissingTag(t *testing.T) {
	s := fixture(t)
	s.epochScale = 1
	s.native = func(string, []uint32, bool) (result, error) {
		return result{Rows: [][]any{{int64(0), nil, int64(2)}}}, nil
	}
	st, _, err := parse("SELECT count(v) FROM cpu WHERE time>=0 AND time<1000000000 GROUP BY time(1s),host fill(none)", "demo", "")
	if err != nil {
		t.Fatal(err)
	}
	rows, err := s.execute(context.Background(), st)
	if err != nil || len(rows) != 1 {
		t.Fatal(rows, err)
	}
	if tag, ok := rows[0].Tags["host"]; !ok || tag != "" {
		t.Fatalf("expected explicit empty tag, got %v", rows[0].Tags)
	}
}

func TestDirectSumsKeepNullAndZeroWithoutCounts(t *testing.T) {
	s := fixture(t)
	s.epochScale = 1
	s.native = func(sql string, _ []uint32, _ bool) (result, error) {
		if strings.Contains(sql, "count(") {
			return result{}, fmt.Errorf("unexpected extra count in %s", sql)
		}
		return result{Rows: [][]any{
			{int64(0), "a", nil, int64(0)},
			{int64(1000), "a", float64(0), nil},
			{int64(2000), "a", nil, nil},
		}}, nil
	}
	st, _, err := parse("SELECT sum(v),sum(n) FROM cpu WHERE time>=0 AND time<3000000000 GROUP BY time(1s),host fill(none)", "demo", "")
	if err != nil {
		t.Fatal(err)
	}
	rows, err := s.execute(context.Background(), st)
	if err != nil || len(rows) != 1 || fmt.Sprint(rows[0].Values) != "[[0 <nil> 0] [1000000000 0 <nil>]]" {
		t.Fatal(rows, err)
	}
	if len(s.tables["cpu"].data) != 0 {
		t.Fatal("retained projected rows in reduction cache")
	}
}
