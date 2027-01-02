package main

import (
	"encoding/json"
	"fmt"
	"github.com/timescale/tsbs/pkg/data"
	"math"
	"slices"
)

type reference struct {
	fingerprint string
	tags        [][]any
	values      [][10]byte
}

func (ref *reference) add(p *data.Point) {
	i := len(ref.values)
	if i < len(ref.tags) {
		ref.tags[i] = append([]any{}, p.TagValues()...)
	}
	var v [10]byte
	for j, x := range p.FieldValues() {
		v[j] = byte(x.(int64))
	}
	ref.values = append(ref.values, v)
}

// Evaluate each query directly against simulator points.
// Exact integer timestamps are essential here: adjacent ns can round together.
type key struct {
	t    int64
	host string
}
type stats struct {
	n    int
	data [10]int
}

func (ref *reference) verify(name string, r request, rows []row) {
	hosts := len(ref.tags)
	raw := r.Interval == 0
	grouped := len(r.Group) > 0
	latest := len(r.Latest) > 0
	selected := make([]bool, hosts)
	for i, tags := range ref.tags {
		selected[i] = true
		for _, f := range r.Filters {
			if f[0] != "hostname" {
				continue
			}
			if f[1] == "eq" {
				selected[i] = tags[0] == f[2]
			} else {
				selected[i] = slices.Contains(f[2].([]string), tags[0].(string))
			}
		}
	}
	want := map[key]*stats{}
	// Skip points outside this page without walking the entire fixture.
	first := max(int64(0), (r.Start-start.UnixNano())/int64(step)) * int64(hosts)
	stop := min(int64(len(ref.values)), ((r.End-start.UnixNano()+int64(step)-1)/int64(step))*int64(hosts))
	if latest {
		first = int64(len(ref.values) - hosts)
	}
	for j, v := range ref.values[first:stop] {
		i := int(first) + j
		h := i % hosts
		t := start.UnixNano() + int64(i/hosts)*int64(step)
		if !selected[h] || t < r.Start || t >= r.End {
			continue
		}
		if raw {
			if latest && i < len(ref.values)-hosts || !latest && v[0] <= 90 {
				continue
			}
			want[key{t, ref.tags[h][0].(string)}] = nil
			continue
		}
		k := key{t: t / r.Interval * r.Interval}
		if grouped {
			k.host = ref.tags[h][0].(string)
		}
		a := want[k]
		if a == nil {
			a = &stats{}
			want[k] = a
		}
		a.n++
		for j := range r.Aggregates {
			if grouped {
				a.data[j] += int(v[j])
			} else {
				a.data[j] = max(a.data[j], int(v[j]))
			}
		}
	}
	if name == "groupby-orderby-limit" {
		// Reference uses the dense fixture's exact minute boundaries, independent
		// of the server's descending traversal of occupied buckets.
		r.Start = (r.End-1)/r.Interval*r.Interval - 4*r.Interval
		for k := range want {
			if k.t < r.Start {
				delete(want, k)
			}
		}
	}
	if len(rows) != len(want) {
		panic(fmt.Sprintf("%s: got %d expected %d rows", name, len(rows), len(want)))
	}
	if name == "groupby-orderby-limit" && len(rows) != 5 {
		panic("expected five buckets")
	}
	for i, row := range rows {
		t, e := row[0].(json.Number).Int64()
		check(e)
		k := key{t: t}
		if grouped || raw {
			k.host = row[1].(string)
		}
		a, ok := want[k]
		if !ok {
			panic(fmt.Sprintf("%s unexpected key %v", name, k))
		}
		delete(want, k)
		if raw {
			var h int
			_, e = fmt.Sscanf(k.host, "host_%d", &h)
			check(e)
			expected := append([]any{t}, ref.tags[h]...)
			for _, v := range ref.values[int((t-start.UnixNano())/int64(step))*hosts+h] {
				expected = append(expected, v)
			}
			if string(encode(row)) != string(encode(expected)) {
				panic(fmt.Sprintf("raw mismatch %v != %v", row, expected))
			}
			continue
		}
		if name == "groupby-orderby-limit" && t != r.Start+int64(4-i)*r.Interval {
			panic("wrong bucket order")
		}
		offset := 1
		if grouped {
			offset++
		}
		if len(row) != offset+len(r.Aggregates) {
			panic("wrong result width")
		}
		for j := range r.Aggregates {
			expected := float64(a.data[j])
			if grouped {
				expected /= float64(a.n)
			}
			actual, e := row[offset+j].(json.Number).Float64()
			check(e)
			if math.Abs(actual-expected) > 1e-9 {
				panic(fmt.Sprintf("%s %v got %f expected %f", name, k, actual, expected))
			}
		}
	}
}
