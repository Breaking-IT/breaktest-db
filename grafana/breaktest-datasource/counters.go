package main

import (
	"context"
	"fmt"
	"sort"
	"time"
	_ "time/tzdata"

	"github.com/grafana/grafana-plugin-sdk-go/data"
)

const day int64 = 86400000

func midnight(ms int64, zone *time.Location) time.Time {
	y, m, d := time.UnixMilli(ms).In(zone).Date()
	return time.Date(y, m, d, 0, 0, 0, 0, zone)
}

// Paired counters in a dedicated [time_us, rx, tx] table. Subtract
// as integers so a small increase survives beyond float64 precision.
func (d *source) counters(ctx context.Context, q query, start, end, step int64) (*data.Frame, error) {
	zone, err := time.LoadLocation("Europe/Amsterdam")
	if err != nil {
		return nil, err
	}
	lower := start - 60000
	switch q.Mode {
	case "dailySum":
		lower = midnight(end, zone).AddDate(0, 0, -29).UnixMilli()
	case "latestRate":
		lower = end - 300000
	case "dayIncrease":
		lower = end - day - 3600000
	}
	var raw struct{ Data [][]uint64 }
	m, err := d.post(ctx, q.Dataset, "query", map[string]any{"table": q.Table, "start": max(0, lower) * 1000, "end": end*1000 + 1, "format": "columnar"}, q.DisableCompression, &raw)
	if err != nil {
		return nil, err
	}
	if len(raw.Data) != 3 || len(raw.Data[0]) != len(raw.Data[1]) || len(raw.Data[1]) != len(raw.Data[2]) {
		return nil, fmt.Errorf("expected time, rx, tx")
	}
	ts := raw.Data[0]
	sums := map[int64][2]float64{}
	first := 1
	if q.Mode == "dailySum" {
		first = 0
	}
	if q.Mode == "latestRate" {
		if len(ts) < 2 || int64(ts[len(ts)-1]) < (end-120000)*1000 {
			return nil, nil
		}
		first = len(ts) - 1
	}
	for i := first; i < len(ts); i++ {
		t := int64(ts[i])
		bucket := end
		switch q.Mode {
		case "dailySum":
			bucket = midnight(t/1000, zone).UnixMilli()
		case "positiveRate":
			if t < start*1000 {
				continue
			}
			bucket = t / 1000 / step * step
		case "dayIncrease":
			if t <= (end-day)*1000 {
				continue
			}
		}
		pair := sums[bucket]
		for j, col := range raw.Data[1:] {
			value := col[i]
			if q.Mode != "dailySum" {
				value -= min(value, col[i-1])
			}
			v := float64(value)
			switch q.Mode {
			case "positiveRate":
				v *= 8000 / float64(step)
			case "latestRate":
				v *= 8 / float64(max(1, ts[i]-ts[i-1]))
			case "dayIncrease":
				v /= 1e9
			}
			pair[j] += v
		}
		sums[bucket] = pair
	}
	if len(sums) == 0 {
		return nil, nil
	}
	keys := make([]int64, 0, len(sums))
	for k := range sums {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
	times := make([]time.Time, len(keys))
	for i, t := range keys {
		times[i] = time.UnixMilli(t).UTC()
	}
	f := data.NewFrame("", data.NewField("Time", nil, times))
	for j, name := range []string{"Download", "Upload"} {
		if j < len(q.Legends) {
			name = q.Legends[j]
		}
		values := make([]float64, len(keys))
		for i, k := range keys {
			values[i] = sums[k][j]
		}
		f.Fields = append(f.Fields, data.NewField(name, nil, values))
	}
	f.Meta = &data.FrameMeta{Custom: m}
	return f, nil
}
