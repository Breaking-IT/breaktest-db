package main

import (
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

type stubTransport func(*http.Request) (*http.Response, error)

func (f stubTransport) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func stubQuery(t *testing.T, reply func(string) string) {
	t.Helper()
	prev := client.Transport
	t.Cleanup(func() { client.Transport = prev })
	t.Setenv("BREAKTEST_DB_DATASET_READ_TOKEN", "reader")
	client.Transport = stubTransport(func(req *http.Request) (*http.Response, error) {
		if req.URL.Path != "/query" || req.Header.Get("Authorization") != "Bearer reader" || req.FormValue("db") != "tsbs" || req.FormValue("epoch") != "ns" {
			t.Fatalf("unexpected query request %s", req.URL)
		}
		body := `{"results":[{"series":[` + reply(req.FormValue("q")) + `]}]}`
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(body))}, nil
	})
}

func TestOneQueryForAllHostsAndMeasures(t *testing.T) {
	n := 0
	stubQuery(t, func(sql string) string {
		n++
		if !strings.Contains(sql, "max(usage_user) AS usage_user,max(usage_system) AS usage_system") || !strings.Contains(sql, "(hostname = 'host_1' OR hostname = 'host_2')") {
			t.Fatal(sql)
		}
		return `{"values":[[1451606400000000000,7,9]]}`
	})
	r := request{Start: start.UnixNano(), End: end.UnixNano(), Filters: [][]any{{"hostname", "in", []string{"host_1", "host_2"}}}}
	r.metrics("max", 2, time.Minute)
	rows := influxQuery(r)
	if n != 1 || string(encode(rows)) != "[[1451606400000000000,7,9]]" {
		t.Fatal(n, rows)
	}
}

func TestGroupedAverages(t *testing.T) {
	stubQuery(t, func(sql string) string {
		if !strings.Contains(sql, "mean(usage_user)") || !strings.Contains(sql, "time(1h),hostname") {
			t.Fatal(sql)
		}
		return `{"tags":{"hostname":"host_2"},"values":[[1451606400000000000,7.5]]}`
	})
	r := request{Start: start.UnixNano(), End: end.UnixNano(), Group: []string{"hostname"}}
	r.metrics("avg", 1, time.Hour)
	if got := string(encode(influxQuery(r))); got != `[[1451606400000000000,"host_2",7.5]]` {
		t.Fatal(got)
	}
}

func TestInfluxGroupedPagesPreserveBucketEdges(t *testing.T) {
	oldScale, oldPaged := *scale, *paged
	defer func() { *scale, *paged = oldScale, oldPaged }()
	*scale, *paged = 10000, true
	r := request{Start: 5, End: 13*int64(time.Hour) - 1, Group: []string{"hostname"}}
	r.metrics("avg", 10, time.Hour)
	next := r.Start
	pages := 0
	stubQuery(t, func(sql string) string {
		pages++
		stop := min(r.End, int64(pages*4)*int64(time.Hour))
		if !strings.Contains(sql, where(next, stop, "")+" GROUP BY time(1h),hostname") {
			t.Fatal(sql)
		}
		next = stop
		return ""
	})
	influxQuery(r)
	if pages != 4 || next != r.End {
		t.Fatal(pages, next)
	}
}
