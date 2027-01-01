package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/influxdata/influxdb/models"
	iq "github.com/influxdata/influxql"
)

// Copy is a one-shot client. Neither the gateway nor the database receives
// the source credentials or a URL to fetch on the caller's behalf.
type influxSource struct {
	endpoint, database, user, password string
	client                             *http.Client
}

func copyURL(raw string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.ForceQuery {
		return "", errors.New("expected an HTTP(S) base URL without credentials, query or fragment")
	}
	return strings.TrimRight(u.String(), "/"), nil
}

func (s influxSource) query(q string, visit func(*models.Row) error) error {
	form := url.Values{"db": {s.database}, "q": {q}, "epoch": {"ns"}, "chunked": {"true"}, "chunk_size": {"1000"}}
	req, err := http.NewRequest("POST", s.endpoint+"/query", strings.NewReader(form.Encode()))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	if s.user != "" {
		req.SetBasicAuth(s.user, s.password)
	}
	resp, err := s.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("InfluxDB HTTP %d", resp.StatusCode)
	}
	dec := json.NewDecoder(resp.Body)
	dec.UseNumber()
	// Chunked responses are consecutive JSON documents, possibly splitting
	// a single series. A clean EOF after a partial result is still a failure.
	complete := false
	for {
		var doc struct {
			Error   string
			Results []struct {
				Error   string
				Partial bool
				Series  []*models.Row
			}
		}
		if err := dec.Decode(&doc); err != nil {
			if err == io.EOF {
				if complete {
					return nil
				}
				return io.ErrUnexpectedEOF
			}
			return err
		}
		if doc.Error != "" {
			return fmt.Errorf("InfluxDB: %s", doc.Error)
		}
		if len(doc.Results) != 1 {
			return errors.New("expected one InfluxDB statement result")
		}
		part := doc.Results[0]
		if part.Error != "" {
			return fmt.Errorf("InfluxDB: %s", part.Error)
		}
		complete = !part.Partial
		for _, series := range part.Series {
			if series == nil {
				return errors.New("invalid InfluxDB series")
			}
			if series.Partial {
				complete = false
			}
			if err := visit(series); err != nil {
				return err
			}
		}
	}
}

func copyCommand(args []string) error {
	flags := flag.NewFlagSet("copy", flag.ContinueOnError)
	from := flags.String("from", "", "InfluxDB 1.8 URL (INFLUX_USERNAME and INFLUX_PASSWORD)")
	db := flags.String("db", "", "source database")
	to := flags.String("to", "", "new BreakTest database (defaults to source name)")
	dest := flags.String("url", os.Getenv("BT_DB_URL"), "BreakTest DB URL (default http://127.0.0.1:8099)")
	out := flags.String("out", "", "new directory for schema and copy report")
	precision := flags.String("precision", "ns", "destination time precision: ns or ms (truncate sub-millisecond digits, keep every point)")
	dry := flags.Bool("dry-run", false, "inspect source metadata only, without writing")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || *db == "" || *from == "" {
		return errors.New("usage: bt-influxql copy -from URL -db DATABASE [-to NEW_DATABASE] [-precision ns|ms] [-dry-run]")
	}
	if *precision != "ns" && *precision != "ms" {
		return errors.New("-precision must be ns or ms")
	}
	if *to == "" {
		*to = *db
	}
	if !identifier.MatchString(*to) {
		return errors.New("set -to to a new name of 1-64 lowercase letters, digits or underscores")
	}
	if *out == "" {
		*out = *to + ".influx-copy"
	}
	if *dest == "" {
		*dest = "http://127.0.0.1:8099"
	}
	srcURL, err := copyURL(*from)
	if err != nil {
		return err
	}
	dstURL, err := copyURL(*dest)
	if err != nil {
		return err
	}
	token := os.Getenv("BREAKTEST_DB_ADMIN_TOKEN")
	if !*dry && token == "" {
		return errors.New("copy requires BREAKTEST_DB_ADMIN_TOKEN")
	}
	transport := &http.Transport{ResponseHeaderTimeout: 2 * time.Minute, IdleConnTimeout: time.Minute}
	defer transport.CloseIdleConnections()
	src := influxSource{
		endpoint: srcURL, database: *db, user: os.Getenv("INFLUX_USERNAME"), password: os.Getenv("INFLUX_PASSWORD"),
		client: &http.Client{Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
	}
	if src.user == "" && src.password != "" || strings.Contains(src.user, ":") {
		return errors.New("expected INFLUX_USERNAME without a colon")
	}
	plan, err := src.inspect(*to, *precision)
	if err != nil {
		return err
	}
	if *dry {
		return json.NewEncoder(os.Stdout).Encode(plan)
	}
	if err = os.Mkdir(*out, 0700); err != nil {
		return err
	}
	save := func(name string, v any) error {
		data, err := json.MarshalIndent(v, "", "  ")
		if err != nil {
			return err
		}
		if err = os.WriteFile(filepath.Join(*out, name+".tmp"), data, 0600); err != nil {
			return err
		}
		return os.Rename(filepath.Join(*out, name+".tmp"), filepath.Join(*out, name))
	}
	if err = save("report.json", plan); err != nil {
		return err
	}
	post := func(path string, payload any) (result, error) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		return remote(ctx, dstURL, token)(path, payload)
	}
	if _, err = post("/sql", map[string]string{"sql": fmt.Sprintf("CREATE DATABASE %q", *to)}); err != nil {
		return err
	}
	schema := map[string]mapping{}
	for _, table := range plan.Tables {
		err := src.copyTable(table, *to, plan.Precision, post)
		plan.Rows += table.Rows
		if err != nil {
			// Preserve acknowledged progress without ever marking a failed run complete.
			if saveErr := save("report.json", plan); saveErr != nil {
				fmt.Fprintln(os.Stderr, "Could not update incomplete copy report:", saveErr)
			}
			return fmt.Errorf("incomplete copy into %q at %q.%q after %d acknowledged rows in this table: %w (use a fresh destination for retries)", *to, table.Policy, table.Measurement, table.Rows, err)
		}
		if table.Rows > 0 {
			schema[table.Table] = table.gateway()
			fmt.Fprintf(os.Stderr, "%q.%q -> %s (%d rows)\n", table.Policy, table.Measurement, table.Table, table.Rows)
		}
	}
	if err = save("schema.json", schema); err != nil {
		return err
	}
	plan.Complete = true
	if err = save("report.json", plan); err != nil {
		return err
	}
	fmt.Printf("Copied %d rows into %s (%d tables). See %s/report.json. No continuous queries scheduled.\n", plan.Rows, *to, len(schema), *out)
	return nil
}

func (s influxSource) copyTable(t *copyTable, db, precision string, post func(string, any) (result, error)) error {
	path := "/datasets/" + db + "/tables/" + t.Table
	var batch []json.RawMessage
	bytes := 0
	appendRows := func() error {
		if len(batch) == 0 {
			return nil
		}
		r, err := post(path+"/append", map[string]any{"table": t.Table, "rows": batch})
		if err != nil {
			return err
		}
		if r.Accepted != len(batch) {
			return fmt.Errorf("expected %d accepted rows, got %d", len(batch), r.Accepted)
		}
		t.Rows += len(batch)
		batch = nil
		bytes = 0
		return nil
	}
	created := false
	// Explicit field wildcard keeps tag/field names distinct. Grouping by all
	// tags keeps two series with identical timestamps as separate points.
	err := s.query("SELECT *::field FROM "+iq.QuoteIdent(t.Policy, t.Measurement)+" GROUP BY *", func(series *models.Row) error {
		if series.Name != t.Measurement || len(series.Columns) < 2 || series.Columns[0] != "time" {
			return errors.New("unexpected source projection")
		}
		row := make([]any, 1+len(t.Tags)+len(t.Fields))
		for k, v := range series.Tags {
			i, ok := t.tagIndex[k]
			if !ok {
				return fmt.Errorf("unknown tag %q", k)
			}
			if v != "" {
				row[i] = v
			}
		}
		indexes := make([]int, len(series.Columns))
		for j, k := range series.Columns[1:] {
			i, ok := t.fieldIndex[k]
			if !ok {
				return fmt.Errorf("unknown field %q", k)
			}
			indexes[j+1] = i
		}
		for _, values := range series.Values {
			if len(values) != len(indexes) {
				return errors.New("inconsistent source row width")
			}
			stamp, ok := values[0].(json.Number)
			if !ok {
				return errors.New("missing nanosecond timestamp")
			}
			ns, err := stamp.Int64()
			if err != nil || ns < 0 {
				return errors.New("timestamp outside BreakTest range")
			}
			// Validate the original ns value before truncating. Integer
			// division keeps the millisecond boundary exact even above 2^53.
			if precision == "ms" {
				row[0] = ns / int64(time.Millisecond)
			} else {
				row[0] = ns
			}
			for j, i := range indexes[1:] {
				row[i] = values[j+1]
			}
			data, err := json.Marshal(row)
			if err != nil {
				return err
			}
			if !created {
				if _, err = post("/sql", map[string]string{"database": db, "sql": t.ddl(precision)}); err != nil {
					return err
				}
				created = true
			}
			if bytes+len(data) > 6<<20 || len(batch) >= 2000 {
				if err = appendRows(); err != nil {
					return err
				}
			}
			batch = append(batch, data)
			bytes += len(data) + 1
		}
		return nil
	})
	if err != nil {
		return err
	}
	if err = appendRows(); err != nil {
		return err
	}
	if !created {
		return nil
	}
	if _, err = post(path+"/flush", map[string]string{}); err != nil {
		return err
	}
	check, err := post("/sql", map[string]string{"database": db, "sql": fmt.Sprintf("SELECT count(*) FROM %q", t.Table)})
	if err != nil {
		return err
	}
	if len(check.Rows) != 1 || len(check.Rows[0]) != 1 || check.Rows[0][0] != json.Number(fmt.Sprint(t.Rows)) {
		return fmt.Errorf("destination count did not match %d copied rows", t.Rows)
	}
	return nil
}
