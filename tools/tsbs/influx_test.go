package main

import (
	"fmt"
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

func TestMergeHostMaximaByMetric(t *testing.T) {
	n := 0
	stubQuery(t, func(sql string) string {
		n++
		value := 2
		if strings.Contains(sql, "host_1") == strings.Contains(sql, "usage_user") {
			value = 7
		}
		return fmt.Sprintf(`{"values":[[1451606400000000000,%d]]}`, value)
	})
	r := request{Start: start.UnixNano(), End: end.UnixNano(), Filters: [][]any{{"hostname", "in", []string{"host_1", "host_2"}}}}
	r.metrics("max", 2, time.Minute)
	rows := influxQuery(r)
	if n != 4 || string(encode(rows)) != "[[1451606400000000000,7,7]]" {
		t.Fatal(n, rows)
	}
}

func TestAverageWindowsKeepWholeHours(t *testing.T) {
	previous := *scale
	t.Cleanup(func() { *scale = previous })
	*scale = 100
	lo := start.Add(time.Second).UnixNano()
	hi := start.Add(time.Hour + time.Second).UnixNano()
	split := start.Add(time.Hour).UnixNano()
	expected := []string{where(lo, split, ""), where(split, hi, "")}
	stubQuery(t, func(sql string) string {
		if len(expected) == 0 || !strings.Contains(sql, expected[0]) || !strings.Contains(sql, "time(1h),hostname") {
			t.Fatal(sql)
		}
		expected = expected[1:]
		return ""
	})
	r := request{Start: lo, End: hi, Group: []string{"hostname"}}
	r.metrics("avg", 1, time.Hour)
	if len(influxQuery(r)) != 0 || len(expected) != 0 {
		t.Fatal(expected)
	}
}
