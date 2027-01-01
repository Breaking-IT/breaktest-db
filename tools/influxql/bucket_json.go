package main

import (
	"encoding/json"
	"io"
	"math"
	"strconv"

	"github.com/influxdata/influxdb/models"
)

// Single successful epoch query only. Use encoding/json for all user text.
// Values have been checked by directBuckets and contain only signed integers,
// finite floats or null. Bound temporary storage independently of row count.
func writeBuckets(w io.Writer, series []*models.Row) {
	buf := make([]byte, 0, 64<<10)
	buf = append(buf, `{"results":[{"statement_id":0,"series":[`...)
	for i, row := range series {
		if i != 0 {
			buf = append(buf, ',')
		}
		meta := *row
		meta.Values = nil
		header, _ := json.Marshal(meta)
		buf = append(buf, header[:len(header)-1]...)
		buf = append(buf, `,"values":[`...)
		for j, values := range row.Values {
			if j != 0 {
				buf = append(buf, ',')
			}
			buf = append(buf, '[')
			for k, v := range values {
				if k != 0 {
					buf = append(buf, ',')
				}
				switch n := v.(type) {
				case int64:
					buf = strconv.AppendInt(buf, n, 10)
				case float64:
					// Match encoding/json's shortest decimal and exponent thresholds.
					if a := math.Abs(n); a != 0 && (a < 1e-6 || a >= 1e21) {
						exponent, _ := json.Marshal(n)
						buf = append(buf, exponent...)
					} else {
						buf = strconv.AppendFloat(buf, n, 'f', -1, 64)
					}
				case nil:
					buf = append(buf, "null"...)
				}
			}
			buf = append(buf, ']')
			if len(buf) >= 60<<10 {
				if _, err := w.Write(buf); err != nil {
					return
				}
				buf = buf[:0]
			}
		}
		buf = append(buf, ']', '}')
	}
	buf = append(buf, "]}]}\n"...)
	_, _ = w.Write(buf)
}
