package main

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/influxdata/influxdb/models"
	"github.com/influxdata/influxdb/query"
)

func fixture(t *testing.T) *store {
	t.Helper()
	return &store{db: "demo", tags: map[string]bool{"host": true}, sql: func(sql string) (result, error) {
		var text string
		switch {
		case strings.Contains(sql, `avg("v")`) && strings.Contains(sql, `sum("n")`):
			text = `{"rows":[["a",2,3,2,14],["b",2,15,2,14]]}`
		case strings.Contains(sql, `avg("n")`):
			text = `{"rows":[[4,7]]}`
		case strings.Contains(sql, `sum("n")`):
			text = `{"rows":[["a",2,14],["b",2,14]]}`
		case strings.Contains(sql, "!="):
			text = `{"rows":[[2,30]]}`
		case strings.HasPrefix(sql, "SELECT \"host\", count("):
			text = `{"rows":[["a",2,3],["b",2,15]]}`
		case strings.Contains(sql, "GROUP BY bucket,"):
			text = `{"rows":[[0,"a",1,1],[1000,"b",1,10],[2000,"a",1,5],[3000,"b",1,20]]}`
		case strings.HasPrefix(sql, "SELECT time_bucket("):
			text = `{"rows":[[0,1,1],[1000,1,10],[2000,1,5],[3000,1,20]]}`
		case strings.HasPrefix(sql, "SELECT count("):
			if strings.Contains(sql, "AND") && strings.Contains(sql, "host") {
				text = `{"rows":[[2,3]]}`
			} else {
				text = `{"rows":[[4,9]]}`
			}
		case sql == "SHOW TABLES":
			text = `{"rows":[["cpu"]]}`
		case sql == "DESCRIBE \"cpu\"":
			text = `{"rows":[["time","timestamp_ms"],["host","text"],["v","float64"],["n","int64"],["ok","boolean"]]}`
		case strings.HasPrefix(sql, "SHOW VALUES"):
			text = `{"rows":[["a"],["b"]]}`
		case strings.HasPrefix(sql, "SELECT * FROM \"cpu\" WHERE time >= 0 AND time <= "):
			text = `{"columns":["time","host","v","n","ok"],"rows":[[0,"a",1,5,true],[1000,"b",10,6,false],[2000,"a",5,9,true],[3000,"b",20,8,true]]}`
		default:
			return result{}, fmt.Errorf("unexpected SQL %s", sql)
		}
		var r result
		d := json.NewDecoder(strings.NewReader(text))
		d.UseNumber()
		return r, d.Decode(&r)
	}, tables: map[string]*table{}, remaining: maxRows}
}
func run(t *testing.T, text string) []*models.Row {
	t.Helper()
	st, _, err := parse(text, "demo", "")
	if err != nil {
		t.Fatal(err)
	}
	r, err := fixture(t).execute(context.Background(), st)
	if err != nil {
		t.Fatal(err)
	}
	return r
}
func TestQueries(t *testing.T) {
	for _, c := range []struct{ q, want string }{
		{"SELECT mean(v),count(v) FROM cpu", "[[9 4]]"},
		{"SELECT mean(v) FROM cpu WHERE host='a'", "[[3]]"},
		{"SELECT mean(v),sum(n) FROM cpu GROUP BY host", "[[3 14] [15 14]]"},
		{"SELECT derivative(v,1s) FROM cpu GROUP BY host", "[[2] [5]]"},
		{"SELECT mean(v) FROM cpu WHERE time>=0 AND time<4000000000 GROUP BY time(1s),host fill(linear)", "[[1] [3] [5] [<nil>] [<nil>] [10] [15] [20]]"},
		{"SELECT max(m) FROM (SELECT mean(v) as m FROM cpu WHERE time>=0 AND time<4000000000 GROUP BY time(1s))", "[[20]]"},
		{"SELECT percentile(v,50) FROM /cp.*/ WHERE host =~ /a/", "[[1]]"},
		{"SELECT last(v),host FROM cpu", "[[20 b]]"},
		{"SELECT v FROM cpu WHERE ok=true AND n>=8 ORDER BY time DESC LIMIT 1", "[[20]]"},
		{"SELECT v FROM cpu GROUP BY host LIMIT 1 OFFSET 1 SLIMIT 1 SOFFSET 1", "[[20]]"},
		{"SELECT sum(v) FROM cpu WHERE host!='a'", "[[30]]"},
		{"SELECT count(distinct(n)) FROM cpu", "[[4]]"},
		{"SELECT cumulative_sum(n) FROM cpu", "[[5] [11] [20] [28]]"},
		{"SELECT difference(n) FROM cpu", "[[1] [3] [-1]]"},
		{"SELECT non_negative_difference(n) FROM cpu", "[[1] [3]]"},
		{"SELECT elapsed(v,1ms) FROM cpu", "[[1000] [1000] [1000]]"},
		{"SELECT moving_average(v,2) FROM cpu", "[[5.5] [7.5] [12.5]]"},
		{"SELECT integral(v,1s) FROM cpu", "[[25.5]]"},
		{"SELECT abs(v-3) FROM cpu", "[[2] [7] [2] [17]]"},
		{"SELECT median(v),spread(v) FROM cpu", "[[7.5 19]]"},
		{"SELECT top(v,2) FROM cpu", "[[10] [20]]"},
		{"SHOW TAG VALUES FROM cpu WITH KEY = host", "[[host a] [host b]]"},
		{"SHOW SERIES", "[[cpu,host=a] [cpu,host=b]]"},
		{"SHOW MEASUREMENTS", "[[cpu]]"},
		{"SHOW TAG KEYS FROM cpu", "[[host]]"},
		{"SHOW FIELD KEYS FROM cpu", "[[n integer] [ok boolean] [v float]]"},
	} {
		t.Run(c.q, func(t *testing.T) {
			var got [][]any
			for _, r := range run(t, c.q) {
				for _, row := range r.Values {
					if r.Columns[0] == "time" {
						row = row[1:]
					}
					got = append(got, row)
				}
			}
			if fmt.Sprint(got) != c.want {
				t.Errorf("got %v want %s", got, c.want)
			}
		})
	}
}
func TestTimezone(t *testing.T) {
	for _, c := range []struct{ ns, offset int64 }{{1711846799, 3600}, {1711846800, 7200}, {1729990799, 7200}, {1729990800, 3600}} {
		st, _, _ := parse("select v from cpu limit 1 tz('Europe/Amsterdam')", "demo", "")
		s := fixture(t)
		read := s.sql
		s.sql = func(sql string) (result, error) {
			r, e := read(sql)
			if strings.HasPrefix(sql, "SELECT") {
				r.Rows = r.Rows[:1]
				r.Rows[0][0] = json.Number(fmt.Sprint(c.ns * 1000))
			}
			return r, e
		}
		r, err := s.execute(context.Background(), st)
		if err != nil {
			t.Fatal(err)
		}
		_, offset := r[0].Values[0][0].(time.Time).Zone()
		if int64(offset) != c.offset {
			t.Fatal(offset)
		}
	}
}
func TestWriteScope(t *testing.T) {
	for _, q := range []string{"select moving_average(v,999999999) from cpu", "SELECT v INTO roll FROM cpu", "SELECT mean(v) FROM other.autogen.cpu", "DROP DATABASE demo", "SELECT v FROM cpu;SELECT n FROM cpu", "SELECT v FROM cpu; DROP DATABASE demo"} {
		st, _, err := parse(q, "demo", "")
		if err == nil {
			_, err = fixture(t).execute(context.Background(), st)
		}
		if err == nil {
			t.Fatal(q)
		}
	}
	if _, _, err := parse("SELECT v INTO wrong FROM cpu", "demo", "roll"); err == nil {
		t.Fatal("destination mismatch")
	}
	_, cq, err := parse("CREATE CONTINUOUS QUERY aq ON demo BEGIN SELECT mean(v) AS v INTO roll FROM cpu GROUP BY time(1s),host END", "demo", "roll")
	if err != nil || cq == nil {
		t.Fatal(err)
	}
	rows := run(t, "SELECT mean(v) AS v FROM cpu GROUP BY host")
	target := table{cols: map[string]int{"time": 0, "host": 1, "v": 2}, tick: 1000000}
	b, err := target.batch(rows)
	if err != nil || fmt.Sprint(b) != "[[0 a 3] [0 b 15]]" {
		t.Fatal(b, err)
	}
}

func TestAdvancedFunctions(t *testing.T) {
	for _, q := range []string{
		"SELECT mode(n) FROM cpu",
		"SELECT sample(n,2) FROM cpu",
		"SELECT bottom(n,2) FROM cpu",
		"SELECT distinct(n) FROM cpu",
		"SELECT stddev(v) FROM cpu",
		"SELECT sqrt(v)+pow(v,2) FROM cpu",
		"SELECT exponential_moving_average(v,2) FROM cpu",
		"SELECT non_negative_derivative(n,1s) FROM cpu",
		"SELECT derivative(mean(v),1s) FROM cpu WHERE time>=0 AND time<4000000000 GROUP BY time(1s)",
		"SELECT holt_winters(mean(v),2,0) FROM cpu WHERE time>=0 AND time<4000000000 GROUP BY time(1s)",
	} {
		t.Run(q, func(t *testing.T) {
			r := run(t, q)
			if len(r) != 1 || len(r[0].Values) == 0 {
				t.Fatal("empty result")
			}
		})
	}
}

func TestRawBudgetAndLimit(t *testing.T) {
	for _, q := range []string{"SELECT v FROM cpu", "SELECT v FROM cpu ORDER BY time DESC LIMIT 2 OFFSET 1"} {
		st, _, _ := parse(q, "demo", "")
		s := fixture(t)
		read := s.sql
		s.remaining = 3
		s.sql = func(sql string) (result, error) {
			r, err := read(sql)
			if strings.HasPrefix(sql, "SELECT") && strings.Contains(q, "LIMIT") {
				if !strings.HasSuffix(sql, "ORDER BY time DESC LIMIT 3") || !strings.Contains(sql, "IS NOT NULL") {
					t.Fatal(sql)
				}
				r.Rows = [][]any{r.Rows[3], r.Rows[2], r.Rows[1]}
			}
			return r, err
		}
		rows, err := s.execute(context.Background(), st)
		if strings.Contains(q, "LIMIT") {
			if err != nil || len(rows) != 1 || len(rows[0].Values) != 2 || rows[0].Values[0][1] != 5.0 || rows[0].Values[1][1] != 10.0 {
				t.Fatal(rows, err)
			}
		} else if err == nil {
			t.Fatal("partial result returned")
		}
	}
}

func TestIntegerMeanUsesReduction(t *testing.T) {
	s := fixture(t)
	s.remaining = 0
	st, _, err := parse("SELECT mean(n) FROM cpu", "demo", "")
	if err != nil {
		t.Fatal(err)
	}
	rows, err := s.execute(context.Background(), st)
	if err != nil || len(rows) != 1 || len(rows[0].Values) != 1 || rows[0].Values[0][1] != 7.0 {
		t.Fatal(rows, err)
	}
}

func TestRawCacheDimensionOrder(t *testing.T) {
	s := fixture(t)
	tab, err := s.describe("cpu")
	if err != nil {
		t.Fatal(err)
	}
	calls := 0
	s.native = func(_ string, dims []uint32, raw bool) (result, error) {
		calls++
		if !raw || fmt.Sprint(dims) != "[1 2]" {
			t.Fatal(dims)
		}
		return result{Columns: []string{"time", "host", "v", "n", "ok"}}, nil
	}
	for _, keys := range [][]string{{"host", "v"}, {"v", "host"}} {
		if _, err := s.read("cpu", tab, 0, 1000000000, &query.IteratorOptions{Dimensions: keys}); err != nil {
			t.Fatal(err)
		}
	}
	if calls != 1 {
		t.Fatal(calls)
	}
}

func TestSharedReductionRead(t *testing.T) {
	s := fixture(t)
	read := s.sql
	scans := 0
	s.sql = func(sql string) (result, error) {
		if !strings.HasPrefix(sql, "SELECT") {
			return read(sql)
		}
		scans++
		for _, term := range []string{`count("v")`, `avg("v")`, `sum("v")`, `count("n")`, `sum("n")`} {
			if strings.Count(sql, term) != 1 {
				return result{}, fmt.Errorf("expected one %s in %s", term, sql)
			}
		}
		return result{Rows: [][]any{{json.Number("2"), json.Number("3.5"), json.Number("7"), json.Number("1"), json.Number("0")}}}, nil
	}
	st, _, err := parse("SELECT mean(v),sum(v),count(v),sum(n) FROM cpu", "demo", "")
	if err != nil {
		t.Fatal(err)
	}
	rows, err := s.execute(context.Background(), st)
	if err != nil || scans != 1 || len(rows) != 1 || fmt.Sprint(rows[0].Values[0][1:]) != "[3.5 7 2 0]" {
		t.Fatal(rows, scans, err)
	}
}

func TestWideReductionFallback(t *testing.T) {
	s := fixture(t)
	read := s.sql
	s.sql = func(sql string) (result, error) {
		if !strings.HasPrefix(sql, "SELECT") {
			return read(sql)
		}
		if strings.Contains(sql, `sum("n")`) && strings.Contains(sql, `avg("v")`) {
			return result{}, fmt.Errorf("400 narrow dataset aggregation")
		}
		if strings.Contains(sql, `sum("n")`) {
			return result{Rows: [][]any{{json.Number("2"), json.Number("7")}}}, nil
		}
		return result{Rows: [][]any{{json.Number("1"), json.Number("3.5")}}}, nil
	}
	st, _, err := parse("SELECT mean(v),sum(n) FROM cpu", "demo", "")
	if err != nil {
		t.Fatal(err)
	}
	rows, err := s.execute(context.Background(), st)
	if err != nil || len(rows) != 1 || fmt.Sprint(rows[0].Values[0][1:]) != "[3.5 7]" {
		t.Fatal(rows, err)
	}
}
