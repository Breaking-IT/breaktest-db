package main

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/grafana/grafana-plugin-sdk-go/backend"
)

// Launched with a temporary local server by tools/test_grafana_tags.py.
func TestLocalTagServer(t *testing.T) {
	port := os.Getenv("BT_TAG_TEST_PORT")
	if port == "" {
		t.Skip("run tools/test_grafana_tags.py for live DB coverage")
	}
	ctx := context.Background()
	d := source{cfg: config{Runs: "demo", Datasets: "ports"}, base: "http://127.0.0.1:" + port, token: os.Getenv("BREAKTEST_DB_DATASET_READ_TOKEN"), runToken: os.Getenv("BREAKTEST_DB_RUN_TAGS_READ_TOKEN"), http: &http.Client{Timeout: 5 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
	values, err := d.tagValues(ctx, []string{"tag-values", "ports", "usw_ports", "device_name", "0", "1000"})
	if err != nil || len(values) != 1 || values[0] != "device1" {
		t.Fatalf("dataset tags %v %v", values, err)
	}
	tags, err := d.runTags(ctx, "demo")
	if err != nil || len(tags["service"]) != 10 {
		t.Fatalf("run tags %v %v", tags, err)
	}
	start := time.Unix(946684800, 0)
	b := backend.DataQuery{TimeRange: backend.TimeRange{From: start, To: start.Add(time.Second)}, JSON: []byte(`{"run":"demo","mode":"runTags","groupBy":["service"],"fields":["count","p95_ms"]}`)}
	f, err := d.execute(ctx, b)
	if err != nil {
		t.Fatal(err)
	}
	if f == nil || f.Rows() != 1 || len(f.Fields) != 21 || !f.Fields[0].At(0).(time.Time).Equal(start) {
		t.Fatalf("unexpected frame %v", f)
	}
	n := 0
	for i := 0; i < 10; i++ {
		if f.Fields[1+i*2].Name != fmt.Sprintf("api%d count", i) {
			t.Fatal("unexpected service")
		}
		n += int(*f.Fields[1+i*2].At(0).(*float64))
	}
	if n != 50000 {
		t.Fatalf("got %d requests", n)
	}
}
