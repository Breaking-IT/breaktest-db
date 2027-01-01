//go:build native && cgo

package main

import (
	"encoding/binary"
	"math"
	"testing"
)

func TestSnapshotDecode(t *testing.T) {
	// One column, two series, four distinct scalar types and a null.
	b := []byte{0, 1, 0, 0, 0, 1, 0, 0, 0, 'v', 3, 0, 0, 0, 0, 2, 3, 1, 0, 0, 0, 'x'}
	boundary := len(b)
	b = append(b, 2, 0, 0, 0, 5)
	b = binary.LittleEndian.AppendUint64(b, math.MaxUint64)
	b = append(b, 6)
	b = binary.LittleEndian.AppendUint64(b, math.Float64bits(-2.25))
	r, err := decodeSnapshot(b, true)
	if err != nil || len(r.seriesSizes) != 2 || r.seriesSizes[0] != 3 || r.Rows[0][0] != nil || r.Rows[1][0] != true || r.Rows[2][0] != "x" || r.Rows[3][0] != uint64(math.MaxUint64) || r.Rows[4][0] != -2.25 {
		t.Fatal(r, err)
	}
	for i := range b {
		if i == boundary || i == 10 {
			continue
		}
		if _, err := decodeSnapshot(b[:i], true); err == nil {
			t.Fatalf("accepted truncation at byte %d", i)
		}
	}
}
