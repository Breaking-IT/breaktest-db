package main

import (
	"fmt"
	"math"
	"time"
)

var ticksPerSecond = map[string]int64{
	"timestamp_s": 1, "timestamp_ms": 1_000,
	"timestamp_us": 1_000_000, "timestamp_ns": 1_000_000_000,
}

// The DB includes the start and excludes the end. Round the start up
// to the next representable tick and include the exact Grafana end.
func bounds(start, end, step, ticks int64) (lo, hi, width int64, err error) {
	if ticks == 1 {
		return (start + 999) / 1000, end/1000 + 1, (step + 999) / 1000, nil
	}
	scale := ticks / 1000
	if end > (math.MaxInt64-1)/scale || step > math.MaxInt64/scale {
		return 0, 0, 0, fmt.Errorf("time range or interval exceeds table precision")
	}
	return start * scale, end*scale + 1, step * scale, nil
}

func instant(t, ticks int64) time.Time {
	return time.Unix(t/ticks, (t%ticks)*(1_000_000_000/ticks)).UTC()
}
