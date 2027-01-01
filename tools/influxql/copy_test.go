package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/influxdata/influxdb/models"
)

func TestCopyCredentialsAndMetadata(t *testing.T) {
	t.Setenv("INFLUX_USERNAME", "reader")
	t.Setenv("INFLUX_PASSWORD", "source-only")
	t.Setenv("BREAKTEST_DB_ADMIN_TOKEN", "destination-only")
	source := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		u, p, ok := r.BasicAuth()
		if !ok || u != "reader" || p != "source-only" || r.URL.RawQuery != "" || r.FormValue("db") != "demo" || r.FormValue("chunked") != "true" || r.FormValue("epoch") != "ns" {
			t.Error("wrong source authorization or query parameters")
		}
		var series string
		switch r.FormValue("q") {
		case "SHOW RETENTION POLICIES":
			series = `{"values":[["autogen","0s","0s",1,true]]}`
		case "SHOW CONTINUOUS QUERIES":
			http.Error(w, "forbidden", 403)
			return
		case "SHOW FIELD KEYS":
			series = `{"name":"cpu","values":[["v","integer"]]}`
		case "SHOW TAG KEYS":
			series = `{"name":"cpu","values":[["host"]]}`
		default:
			if !strings.HasPrefix(r.FormValue("q"), "SELECT *::field FROM ") {
				t.Error("unexpected source statement")
			}
			series = `{"name":"cpu","columns":["time","v"],"tags":{"host":"demo"},"values":[[1793664000000000001,9007199254740993]]}`
		}
		fmt.Fprintf(w, `{"results":[{"series":[%s]}]}`, series)
	}))
	defer source.Close()
	dest := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer destination-only" {
			t.Error("wrong target authorization")
		}
		b, _ := io.ReadAll(r.Body)
		if strings.Contains(string(b), "source-only") {
			t.Error("leaked source credentials")
		}
		switch r.URL.Path {
		case "/datasets/demo/tables/cpu/append":
			if !strings.Contains(string(b), `[1793664000000000001,"demo",9007199254740993]`) {
				t.Error("lost precision")
			}
			fmt.Fprint(w, `{"accepted":1}`)
		case "/sql":
			if strings.Contains(string(b), "SELECT count") {
				fmt.Fprint(w, `{"rows":[[1]]}`)
			} else {
				fmt.Fprint(w, "{}")
			}
		case "/datasets/demo/tables/cpu/flush":
			fmt.Fprint(w, "{}")
		default:
			t.Error("unexpected target request")
		}
	}))
	defer dest.Close()
	out := filepath.Join(t.TempDir(), "copy")
	if err := copyCommand([]string{"-from", source.URL, "-db", "demo", "-url", dest.URL, "-out", out}); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(filepath.Join(out, "report.json"))
	var report copyReport
	if err != nil || json.Unmarshal(b, &report) != nil || !report.Complete || report.Rows != 1 || len(report.Warnings) != 1 || strings.Contains(string(b), "-only") {
		t.Fatal("invalid copy report")
	}
}

func TestCopyRejectsUnsafeEndpointsAndIncompleteReads(t *testing.T) {
	for _, raw := range []string{"http://user:pass@localhost", "http://localhost/?p=pass", "file:///tmp/x"} {
		if _, err := copyURL(raw); err == nil {
			t.Error("accepted invalid endpoint")
		}
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"results":[{"partial":true,"series":[{"name":"cpu","partial":true}]}]}`)
	}))
	defer server.Close()
	s := influxSource{endpoint: server.URL, client: server.Client()}
	if err := s.query("SHOW FIELD KEYS", func(*models.Row) error { return nil }); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatal(err)
	}
}

func TestCopyPrecisionValidation(t *testing.T) {
	err := copyCommand([]string{"-from", "http://127.0.0.1:8086", "-db", "demo", "-dry-run", "-precision", "seconds"})
	if err == nil || !strings.Contains(err.Error(), "-precision") {
		t.Fatalf("expected invalid precision, got %v", err)
	}
}
