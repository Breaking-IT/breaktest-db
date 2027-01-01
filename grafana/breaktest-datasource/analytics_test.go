package main

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"

	"github.com/grafana/grafana-plugin-sdk-go/backend"
)

func TestTableClocks(t *testing.T) {
	for _, test := range []struct {
		kind          string
		lo, hi, width int64
	}{
		{"timestamp_s", 2, 4, 2},
		{"timestamp_ms", 1001, 3001, 1500},
		{"timestamp_us", 1001000, 3000001, 1500000},
		{"timestamp_ns", 1001000000, 3000000001, 1500000000},
	} {
		ticks := ticksPerSecond[test.kind]
		lo, hi, width, err := bounds(1001, 3000, 1500, ticks)
		if err != nil || lo != test.lo || hi != test.hi || width != test.width || !instant(hi-1, ticks).Equal(time.Unix(3, 0)) {
			t.Errorf("%s: %d %d %d %v", test.kind, lo, hi, width, err)
		}
	}
	if _, _, _, err := bounds(0, math.MaxInt64/1000000+1, 1000, 1000000000); err == nil {
		t.Fatal("expected nanosecond overflow")
	}
}

const shopStatus = `{"pending_rows":5,"profile":{"settings":{"flush_ms":500},"tables":{"checkout":[["time","timestamp_ms",false],["route","text",false],["duration_ms","int32",true]]},"rollups":{"checkout":{"dimension":"route","field":"duration_ms","intervals":[1000]}}}}`

func TestDiscoveryIsScoped(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/datasets/shop/status" || r.Method != "POST" || r.Header.Get("Authorization") != "Bearer reader" {
			t.Error("unexpected status request")
		}
		fmt.Fprint(w, shopStatus)
	}))
	defer srv.Close()
	d := source{cfg: config{Datasets: "shop"}, http: srv.Client(), base: srv.URL, token: "reader"}
	for path, status := range map[string]int{"schema/shop": 200, "schema/other": 400, "schema/shop/delete": 404, "status": 404} {
		var got *backend.CallResourceResponse
		err := d.CallResource(context.Background(), &backend.CallResourceRequest{Method: "GET", Path: path}, backend.CallResourceResponseSenderFunc(func(r *backend.CallResourceResponse) error { got = r; return nil }))
		if err != nil || got == nil || got.Status != status {
			t.Fatalf("%s: %v %v", path, got, err)
		}
		if status == 200 {
			var s map[string]any
			if json.Unmarshal(got.Body, &s) != nil || len(s) != 2 || s["tables"] == nil || s["rollups"] == nil {
				t.Fatalf("unexpected schema %s", got.Body)
			}
		}
	}
}

func TestAnalyticsAndRawColumns(t *testing.T) {
	// Compare JSON semantically, including the numeric and list filter types.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var want, reply string
		switch r.URL.Path {
		case "/datasets/shop/status":
			fmt.Fprint(w, shopStatus)
			return
		case "/datasets/shop/aggregate":
			want = `{"table":"checkout","format":"columnar","start":1000,"end":2000,"interval":1000,"origin":0,"use_rollups":false,"explain":true,"profile":true,"aggregates":[["count","*"],["percentile","duration_ms",95]],"filters":[["duration_ms","gte",100],["route","in",["/pay"]]],"calculate":[["twice","count_all","*",2]],"compare":{"shift":"-1s"},"fill":"null"}`
			reply = `{"columns":["time","count_all","p95_duration_ms","twice","baseline_count_all","difference_count_all","percent_change_count_all","baseline_p95_duration_ms","difference_p95_duration_ms","percent_change_p95_duration_ms","baseline_twice","difference_twice","percent_change_twice"],"times":[1000],"offsets":[0,1],"groups":[[]],"group_ids":[0],"values":[[2],[300],[4],[1],[1],[100],[120],[180],[150],[2],[2],[100]],"plan":{"interval":null},"profile":{"read_us":2},"baseline_plan":{"interval":null},"baseline_profile":{"read_us":3}}`
		case "/datasets/shop/query":
			want = `{"table":"checkout","format":"columnar","start":1000,"end":2000,"columns":["duration_ms","route"],"filters":[["duration_ms","is_null"]],"order_by":["time","desc"],"limit":1,"offset":2}`
			reply = `{"columns":["duration_ms","route"],"data":[[null],["/pay"]]}`
		default:
			t.Error(r.URL.Path)
			return
		}
		var expected, actual any
		if json.Unmarshal([]byte(want), &expected) != nil || json.NewDecoder(r.Body).Decode(&actual) != nil || !reflect.DeepEqual(expected, actual) {
			t.Errorf("request: %v, want %s", actual, want)
		}
		fmt.Fprint(w, reply)
	}))
	defer srv.Close()
	d := source{cfg: config{Datasets: "shop"}, http: srv.Client(), base: srv.URL}
	b := backend.DataQuery{TimeRange: backend.TimeRange{From: time.UnixMilli(1000), To: time.UnixMilli(1999)}, JSON: json.RawMessage(`{"table":"checkout","origin":0,"useRollups":false,"explain":true,"profile":true,"aggregates":[["count","*"],["percentile","duration_ms",95]],"filters":[["duration_ms","gte",100],["route","in",["/pay"]]],"calculate":[["twice","count_all","*",2]],"compare":{"shift":"-1s"},"fill":"null"}`)}
	f, err := d.execute(context.Background(), b)
	if err != nil {
		t.Fatal(err)
	}
	if len(f.Fields) != 13 || f.Fields[8].Name != "difference_p95_duration_ms" || *f.Fields[8].At(0).(*float64) != 180 || f.Fields[0].At(0).(time.Time).UnixMilli() != 1000 {
		t.Fatal("lost comparison labels, difference or time")
	}
	meta := f.Meta.Custom.(stats)
	if meta.TimeType != "timestamp_ms" || meta.Plan == nil || meta.Profile == nil || meta.BaselinePlan == nil || meta.BaselineProfile == nil {
		t.Fatal(meta)
	}
	b.JSON = json.RawMessage(`{"table":"checkout","mode":"raw","columns":["duration_ms","route"],"filters":[["duration_ms","is_null"]],"orderBy":["time","desc"],"limit":1,"offset":2}`)
	f, err = d.execute(context.Background(), b)
	if err != nil {
		t.Fatal(err)
	}
	if len(f.Fields) != 2 || f.Fields[0].At(0).(*int64) != nil || *f.Fields[1].At(0).(*string) != "/pay" {
		t.Fatal("unexpected projected table")
	}
}

func TestCalendarCounterDelta(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/datasets/shop/status" {
			fmt.Fprint(w, shopStatus)
			return
		}
		var p map[string]any
		if err := json.NewDecoder(r.Body).Decode(&p); err != nil || p["calendar"] != "day" || p["timezone"] != "Europe/Amsterdam" || p["interval"] != nil || !reflect.DeepEqual(p["aggregates"], []any{[]any{"counter_delta", "duration_ms"}}) {
			t.Errorf("unexpected calendar payload %v", p)
		}
		fmt.Fprint(w, `{"columns":["time","counter_delta_duration_ms"],"times":[1743289200000],"groups":[[]],"offsets":[0,1],"group_ids":[0],"values":[[-5]]}`)
	}))
	defer srv.Close()
	d := source{cfg: config{Datasets: "shop"}, http: srv.Client(), base: srv.URL, token: "reader"}
	f, err := d.execute(context.Background(), backend.DataQuery{TimeRange: backend.TimeRange{From: time.Unix(1743289200, 0), To: time.Unix(1743372000, 0)}, JSON: json.RawMessage(`{"table":"checkout","calendarZone":"Europe/Amsterdam","aggregates":[["counter_delta","duration_ms"]]}`)})
	if err != nil || f == nil || *f.Fields[1].At(0).(*float64) != -5 {
		t.Fatal(err)
	}
}
