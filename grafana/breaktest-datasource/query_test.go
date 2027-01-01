package main

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/grafana/grafana-plugin-sdk-go/backend"
)

func TestQueryFormats(t *testing.T) {
	const raw = `{"columns":["time","host","avg_idle"],"times":[1000000,2000000],"groups":[["a"],["b"]],"offsets":[0,2,3],"group_ids":[0,1,1],"values":[[90,null,60]]}`
	for _, compression := range []bool{false, true} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/datasets/monitoring/status" {
				fmt.Fprint(w, `{"profile":{"tables":{"cpu":[["time","timestamp_us",false],["idle","float64",true],["host","text",false]]}}}`)
				return
			}
			if r.URL.Path != "/datasets/monitoring/aggregate" || r.Header.Get("Authorization") != "Bearer test" {
				t.Error("wrong route or auth")
			}
			var req map[string]any
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req["format"] != "columnar" || req["end"] != float64(3000001) {
				t.Error(req)
			}
			if (r.Header.Get("Accept-Encoding") == "gzip") != compression {
				t.Error("wrong encoding")
			}
			if compression {
				w.Header().Set("Content-Encoding", "gzip")
				z := gzip.NewWriter(w)
				fmt.Fprint(z, raw)
				z.Close()
			} else {
				fmt.Fprint(w, raw)
			}
		}))
		d := source{cfg: config{Datasets: "monitoring", Compression: compression}, http: srv.Client(), token: "test", base: srv.URL}
		f, err := d.execute(context.Background(), backend.DataQuery{TimeRange: backend.TimeRange{From: time.Unix(1, 0), To: time.Unix(3, 0)}, JSON: json.RawMessage(`{"table":"cpu","fields":["idle"],"groupBy":["host"],"complement":true}`)})
		if err != nil {
			t.Fatal(err)
		}
		if len(f.Fields) != 3 || f.Fields[2].Name != "b" || *f.Fields[1].At(0).(*float64) != 10 || f.Fields[1].At(1).(*float64) != nil || *f.Fields[2].At(1).(*float64) != 40 {
			t.Fatal("incorrect sparse values")
		}
		if _, err := d.post(context.Background(), "other", "aggregate", nil, false, nil); err == nil {
			t.Fatal("unauthorized dataset")
		}
		srv.Close()
	}
}
func TestMalformed(t *testing.T) {
	q := query{Fields: []string{"x"}}
	c := columns{Times: []int64{0}, Groups: [][]any{{}}, Offsets: []int{0, 1}, GroupIDs: []int{9}, Values: [][]*float64{{nil}}}
	if _, err := q.frame(c, stats{TimeType: "timestamp_us"}); err == nil {
		t.Fatal("invalid group")
	}
}

func TestCounterResetAndLargeNumbers(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"data":[[1000000,2000000,3000000],[100,2,7],[9223372036854775808,9223372036854775811,9223372036854775813]]}`)
	}))
	defer srv.Close()
	d := source{cfg: config{Datasets: "wan"}, http: srv.Client(), base: srv.URL}
	f, err := d.counters(context.Background(), query{Dataset: "wan", Table: "samples", Mode: "positiveRate"}, 1000, 3000, 10000)
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 2; i++ {
		if f.Fields[i].At(0).(float64) != 4 {
			t.Fatal("counter range lost precision or counted a reset")
		}
	}
}
