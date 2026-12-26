package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/grafana/grafana-plugin-sdk-go/backend"
)

func TestTagsScopeAndFrames(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" {
			t.Errorf("method %s", r.Method)
		}
		auth := r.Header.Get("Authorization")
		var q map[string]any
		if err := json.NewDecoder(r.Body).Decode(&q); err != nil {
			t.Error(err)
		}
		switch r.URL.Path {
		case "/datasets/shop/status":
			if auth != "Bearer dataset" {
				t.Error("wrong credential")
			}
			fmt.Fprint(w, shopStatus)
		case "/datasets/shop/tags":
			if auth != "Bearer dataset" || q["tag"] != "route" || q["table"] != "checkout" || q["start"] != float64(1000) || q["end"] != float64(2001) {
				t.Errorf("unexpected tag query %v", q)
			}
			fmt.Fprint(w, `{"values":["/pay",18446744073709551615]}`)
		case "/runs/run-A/query":
			if auth != "Bearer runs" {
				t.Error("wrong run credential")
			}
			switch q["table"] {
			case "tags":
				fmt.Fprint(w, `{"tags":{"device":["mobile","desktop"]}}`)
			case "requests_by_tag":
				if q["start_us"] != float64(1000000) || q["end_us"] != float64(2000000) || q["bucket_us"] != float64(1000000) || q["tag_filters"].(map[string]any)["service"] != "payment" {
					t.Errorf("unexpected run query %v", q)
				}
				fmt.Fprint(w, `{"columns":["time","device","count","errors","avg_ms","p95_ms","p99_ms"],"rows":[[1000000,"mobile",20,1,1.2,5,10],[1000000,"desktop",3,0,2,4,8],[2000000,"desktop",1,1,null,null,null]]}`)
			default:
				t.Errorf("unexpected run table %v", q)
			}
		default:
			t.Errorf("unexpected path %s", r.URL.Path)
		}
	}))
	defer srv.Close()
	settings := backend.DataSourceInstanceSettings{URL: srv.URL, JSONData: []byte(`{"datasets":"shop","runs":"run-A"}`), DecryptedSecureJSONData: map[string]string{"token": "dataset", "runToken": "runs"}}
	ctx := context.Background()
	i, err := newSource(ctx, settings)
	if err != nil {
		t.Fatal(err)
	}
	d := i.(*source)
	defer d.Dispose()
	for path, status := range map[string]int{
		"run-tags/run-A": 200, "run-tags/other": 400, "run-tags/../run-A": 400,
		"tag-values/shop/checkout/route/1000/2000": 200, "tag-values/other/checkout/route/1000/2000": 400,
		"tag-values/shop/checkout/route/2000/1000": 400, "tag-values/shop/checkout/route": 400,
	} {
		var got *backend.CallResourceResponse
		err := d.CallResource(ctx, &backend.CallResourceRequest{Method: "GET", Path: path}, backend.CallResourceResponseSenderFunc(func(r *backend.CallResourceResponse) error { got = r; return nil }))
		if err != nil || got == nil || got.Status != status {
			t.Fatalf("%s %v %v", path, got, err)
		}
		if status == 200 && path[0] == 't' {
			var values []string
			if json.Unmarshal(got.Body, &values) != nil || len(values) != 2 || values[1] != "18446744073709551615" {
				t.Errorf("bad labels %s", got.Body)
			}
		}
	}
	start := time.Unix(946684801, 0)
	b := backend.DataQuery{TimeRange: backend.TimeRange{From: start, To: start.Add(time.Second)}, JSON: []byte(`{"run":"run-A","mode":"runTags","groupBy":["device"],"tagFilters":{"service":"payment"},"fields":["p95_ms","count"]}`)}
	f, err := d.execute(ctx, b)
	if err != nil {
		t.Fatal(err)
	}
	if f.Rows() != 2 || len(f.Fields) != 5 || f.Fields[1].Name != "mobile p95_ms" || !f.Fields[0].At(0).(time.Time).Equal(start) || *f.Fields[1].At(0).(*float64) != 5 || f.Fields[1].At(1).(*float64) != nil || *f.Fields[4].At(1).(*float64) != 1 {
		t.Errorf("bad frame %v", f)
	}
	b.JSON = []byte(`{"run":"shop","mode":"runTags"}`)
	if _, err := d.execute(ctx, b); err == nil {
		t.Error("accepted unconfigured run")
	}
	delete(settings.DecryptedSecureJSONData, "runToken")
	if _, err := newSource(ctx, settings); err == nil {
		t.Error("accepted dataset credential for runs")
	}
}

func TestCascadingVariableResource(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var q map[string]any
		if err := json.NewDecoder(r.Body).Decode(&q); err != nil {
			t.Error(err)
		}
		switch r.URL.Path {
		case "/runs/run-A/query":
			filters, _ := json.Marshal(q["tag_filters"])
			if q["table"] != "tags" || string(filters) != `{"service":["store,west","api"]}` || r.Header.Get("Authorization") != "Bearer runs" {
				t.Errorf("wrong run discovery query: %v", q)
			}
			fmt.Fprint(w, `{"tags":{"device":["phone"]}}`)
		case "/datasets/shop/status":
			fmt.Fprint(w, shopStatus)
		case "/datasets/shop/tags":
			filters, _ := json.Marshal(q["filters"])
			if string(filters) != `[["tag.route","in",["/pay","/cash"]]]` || r.Header.Get("Authorization") != "Bearer dataset" {
				t.Errorf("wrong dataset discovery query: %v", q)
			}
			fmt.Fprint(w, `{"values":["/cash"]}`)
		default:
			t.Errorf("unexpected path %s", r.URL.Path)
		}
	}))
	defer srv.Close()
	d := source{cfg: config{Runs: "run-A", Datasets: "shop"}, base: srv.URL, http: srv.Client(), token: "dataset", runToken: "runs"}
	for _, test := range []struct {
		path, body string
		status     int
	}{
		{"run-tags/run-A", `{"service":["store,west","api"]}`, 200},
		{"tag-values/shop/checkout/route/0/1000", `{"route":["/pay","/cash"]}`, 200},
		{"run-tags/run-A", `{"service":[]}`, 400},
		{"run-tags/run-A", `{"service":[null]}`, 400},
		{"run-tags/run-A", `{"service":null}`, 400},
		{"run-tags/run-A", `{"service":{"regex":"x"}}`, 400},
		{"run-tags/run-B", `{"service":"api"}`, 400},
		{"tag-values/other/checkout/route/0/1000", `{"route":"/pay"}`, 400},
		{"tag-values/shop/checkout/route/0/1000", `{"absent":"x"}`, 400},
	} {
		var got *backend.CallResourceResponse
		err := d.CallResource(context.Background(), &backend.CallResourceRequest{Method: "POST", Path: test.path, Body: []byte(test.body)}, backend.CallResourceResponseSenderFunc(func(r *backend.CallResourceResponse) error { got = r; return nil }))
		if err != nil || got == nil || got.Status != test.status {
			t.Fatalf("request %v got %v, %v", test, got, err)
		}
	}
}

func TestCascadePreservesUnsignedIntegerPrecision(t *testing.T) {
	parent := selections{"id": {"18446744073709551615", "1"}}
	filters, err := parent.datasetFilters([]column{{Name: "id", Type: "uint64"}})
	body, _ := json.Marshal(filters)
	if err != nil || string(body) != `[["tag.id","in",[18446744073709551615,1]]]` {
		t.Fatalf("%s %v", body, err)
	}
}

func TestTypedPanelSelections(t *testing.T) {
	filters := []json.RawMessage{[]byte(`["id","in",["18446744073709551615",1]]`), []byte(`["ok","not_in",["true"]]`), []byte(`["route","in",["123"]]`)}
	err := restoreLists(filters, []column{{Name: "id", Type: "uint64"}, {Name: "ok", Type: "boolean"}, {Name: "route", Type: "text"}})
	raw, _ := json.Marshal(filters)
	if err != nil || string(raw) != `[["id","in",[18446744073709551615,1]],["ok","not_in",[true]],["route","in",["123"]]]` {
		t.Fatalf("%s %v", raw, err)
	}
}
