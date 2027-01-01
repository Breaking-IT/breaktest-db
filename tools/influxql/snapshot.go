//go:build native && cgo

package main

/*
#cgo LDFLAGS: ${SRCDIR}/../../target/release/libbreaktest_db.a
#cgo darwin LDFLAGS: -liconv
#cgo linux LDFLAGS: -ldl -lm -lpthread
#include <stdlib.h>
#include <stdint.h>
#include <stdbool.h>
bool bt_open_snapshot(const char*);
uint8_t *bt_snapshot_sql(const char*,const char*,const uint32_t*,size_t,size_t,size_t*);
void bt_free_snapshot(uint8_t*,size_t);
*/
import "C"

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
	"unsafe"
)

func openSnapshot(path string) error {
	p := C.CString(path)
	defer C.free(unsafe.Pointer(p))
	if !bool(C.bt_open_snapshot(p)) {
		return fmt.Errorf("cannot open snapshot %q", path)
	}
	return nil
}

func snapshot(ctx context.Context, db string) snapshotQuery {
	budget := 32 << 20
	return func(sql string, dims []uint32, raw bool) (result, error) {
		if err := ctx.Err(); err != nil {
			return result{}, err
		}
		if strings.IndexByte(sql, 0) >= 0 {
			return result{}, fmt.Errorf("NUL in SQL")
		}
		name, stmt := C.CString(db), C.CString(sql)
		defer C.free(unsafe.Pointer(name))
		defer C.free(unsafe.Pointer(stmt))
		var length C.size_t
		ptr := C.bt_snapshot_sql(name, stmt, (*C.uint32_t)(unsafe.Pointer(unsafe.SliceData(dims))), C.size_t(len(dims)), C.size_t(budget), &length)
		defer C.bt_free_snapshot(ptr, length)
		if length > C.size_t(budget) {
			return result{}, fmt.Errorf("response limit reached, narrow the time range")
		}
		budget -= int(length)
		if err := ctx.Err(); err != nil {
			return result{}, err
		}
		// All retained strings are copied before releasing Rust's buffer.
		return decodeSnapshot(unsafe.Slice((*byte)(ptr), int(length)), raw)
	}
}

// Each batch has a flag, length-prefixed column names, then runs of rows
// prefixed by series size. All lengths are little-endian uint32.
type decoder []byte

func (d *decoder) take(n int) []byte {
	if n < 0 || n > len(*d) {
		*d = nil
		return nil
	}
	b := (*d)[:n]
	*d = (*d)[n:]
	return b
}
func (d *decoder) size() int {
	b := d.take(4)
	if b == nil {
		return -1
	}
	return int(binary.LittleEndian.Uint32(b))
}
func (d *decoder) text() (string, bool) {
	b := d.take(d.size())
	return string(b), b != nil
}
func (d *decoder) cell(raw bool) (any, bool) {
	b := d.take(1)
	if b == nil {
		return nil, false
	}
	switch b[0] {
	case 0:
		return nil, true
	case 1, 2:
		return b[0] == 2, true
	case 3:
		return d.text()
	case 4, 5, 6:
		data := d.take(8)
		if data == nil {
			return nil, false
		}
		n := binary.LittleEndian.Uint64(data)
		// Raw scans and reductions keep machine types. Catalog and
		// selector adapters consume exact decimal numbers.
		switch b[0] {
		case 4:
			if raw {
				return int64(n), true
			}
			return json.Number(strconv.FormatInt(int64(n), 10)), true
		case 5:
			if raw {
				return n, true
			}
			return json.Number(strconv.FormatUint(n, 10)), true
		default:
			f := math.Float64frombits(n)
			if raw {
				return f, true
			}
			return json.Number(strconv.FormatFloat(f, 'g', -1, 64)), true
		}
	}
	return nil, false
}

func decodeSnapshot(data []byte, raw bool) (result, error) {
	invalid := fmt.Errorf("invalid native snapshot result")
	if len(data) == 0 {
		return result{}, invalid
	}
	if data[0] == 255 {
		msg := string(data[1:])
		if strings.Contains(msg, "404 dataset") {
			return result{}, errNoMeasurement
		}
		return result{}, fmt.Errorf("%s", msg)
	}
	r := result{More: data[0] == 1}
	d := decoder(data[1:])
	width := d.size()
	if width <= 0 || width > len(d)/4 {
		return result{}, invalid
	}
	for range width {
		k, ok := d.text()
		if !ok {
			return result{}, invalid
		}
		r.Columns = append(r.Columns, k)
	}
	for len(d) > 0 {
		n := d.size()
		if n <= 0 || n > maxRows+1-len(r.Rows) || n > len(d)/width {
			return result{}, invalid
		}
		// Native reductions arrive as a single batch with an exact row
		// count. Avoid retaining successively larger slice backing arrays.
		if len(r.Rows) == 0 {
			r.Rows = make([][]any, 0, n)
		}
		r.seriesSizes = append(r.seriesSizes, n)
		for range n {
			row := make([]any, width)
			for i := range row {
				v, ok := d.cell(raw)
				if !ok {
					return result{}, invalid
				}
				row[i] = v
			}
			r.Rows = append(r.Rows, row)
		}
	}
	return r, nil
}
