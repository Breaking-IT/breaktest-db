package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/grafana/grafana-plugin-sdk-go/backend"
	"github.com/grafana/grafana-plugin-sdk-go/backend/datasource"
	"github.com/grafana/grafana-plugin-sdk-go/backend/instancemgmt"
	"github.com/grafana/grafana-plugin-sdk-go/data"
	"golang.org/x/sync/errgroup"
)

const pluginID = "breakingit-breaktest-datasource"

var identifier = regexp.MustCompile("^[a-z0-9_]{1,64}$")

type config struct {
	Datasets, Runs string
	Compression    bool
}
type source struct {
	schemas               sync.Map
	cfg                   config
	base, token, runToken string
	http                  *http.Client
}
type stats struct {
	Coverage        json.RawMessage `json:"coverage,omitempty"`
	Rollup          *bool           `json:"rollup,omitempty"`
	BaselinePlan    json.RawMessage `json:"baseline_plan,omitempty"`
	BaselineProfile json.RawMessage `json:"baseline_profile,omitempty"`
	Bytes           int64           `json:"wireBytes"`
	Encoding        string          `json:"encoding"`
	TimeType        string          `json:"timeType,omitempty"`
	Plan            json.RawMessage `json:"plan,omitempty"`
	Profile         json.RawMessage `json:"profile,omitempty"`
}

func newSource(_ context.Context, s backend.DataSourceInstanceSettings) (instancemgmt.Instance, error) {
	d := &source{base: strings.TrimRight(s.URL, "/"), token: s.DecryptedSecureJSONData["token"], runToken: s.DecryptedSecureJSONData["runToken"]}
	u, err := url.Parse(d.base)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return nil, fmt.Errorf("configure an HTTP(S) database URL")
	}
	if err = json.Unmarshal(s.JSONData, &d.cfg); err != nil {
		return nil, err
	}
	if d.cfg.Datasets == "" && d.cfg.Runs == "" {
		return nil, fmt.Errorf("configure allowed datasets or runs")
	}
	if d.cfg.Datasets != "" {
		if d.token == "" {
			return nil, fmt.Errorf("configure the BreakTest DB token")
		}
		for _, name := range strings.Split(d.cfg.Datasets, ",") {
			if !identifier.MatchString(strings.TrimSpace(name)) {
				return nil, fmt.Errorf("configure valid comma-separated dataset IDs")
			}
		}
	}
	if d.cfg.Runs != "" {
		if d.runToken == "" {
			return nil, fmt.Errorf("configure a run tag read token")
		}
		for _, name := range strings.Split(d.cfg.Runs, ",") {
			if !runID.MatchString(strings.TrimSpace(name)) {
				return nil, fmt.Errorf("configure valid comma-separated run IDs")
			}
		}
	}
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.DisableCompression = true
	tr.Proxy = nil
	tr.MaxIdleConnsPerHost = 16
	tr.MaxConnsPerHost = 16
	d.http = &http.Client{Transport: tr, Timeout: 45 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	return d, nil
}
func (d *source) Dispose() { d.http.CloseIdleConnections() }
func (d *source) post(ctx context.Context, dataset, op string, body any, plain bool, dest any) (stats, error) {
	var m stats
	allowed := false
	for _, id := range strings.Split(d.cfg.Datasets, ",") {
		if strings.TrimSpace(id) == dataset {
			allowed = true
		}
	}
	if !allowed || !identifier.MatchString(dataset) {
		return m, fmt.Errorf("dataset is not configured")
	}
	return d.request(ctx, "/datasets/"+dataset+"/"+op, d.token, body, plain, dest)
}
func (d *source) request(ctx context.Context, path, token string, body any, plain bool, dest any) (stats, error) {
	var m stats
	payload, err := json.Marshal(body)
	if err != nil {
		return m, err
	}
	req, err := http.NewRequestWithContext(ctx, "POST", d.base+path, bytes.NewReader(payload))
	if err != nil {
		return m, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept-Encoding", "identity")
	if d.cfg.Compression && !plain {
		req.Header.Set("Accept-Encoding", "gzip")
	}
	res, err := d.http.Do(req)
	if err != nil {
		return m, err
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		var problem struct{ Error string }
		_ = json.NewDecoder(io.LimitReader(res.Body, 512)).Decode(&problem)
		return m, fmt.Errorf("BreakTest DB HTTP %d %s", res.StatusCode, problem.Error)
	}
	m.Bytes = res.ContentLength
	m.Encoding = res.Header.Get("Content-Encoding")
	var reader io.Reader = res.Body
	switch m.Encoding {
	case "gzip":
		gz, e := gzip.NewReader(reader)
		if e != nil {
			return m, e
		}
		defer gz.Close()
		reader = gz
	case "", "identity":
		m.Encoding = "identity"
	default:
		return m, fmt.Errorf("unsupported response encoding")
	}
	const limit = 64 << 20
	raw, err := io.ReadAll(io.LimitReader(reader, limit+1))
	if err != nil {
		return m, err
	}
	if len(raw) > limit {
		return m, fmt.Errorf("response over 64 MiB, narrow the query")
	}
	// Preserve integer group labels beyond the exact float64 range.
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	return m, decoder.Decode(dest)
}
func (d *source) CheckHealth(ctx context.Context, _ *backend.CheckHealthRequest) (*backend.CheckHealthResult, error) {
	for _, name := range strings.Split(d.cfg.Datasets, ",") {
		if name == "" {
			continue
		}
		if _, err := d.schema(ctx, strings.TrimSpace(name), true); err != nil {
			return &backend.CheckHealthResult{Status: backend.HealthStatusError, Message: fmt.Sprintf("Cannot read dataset %s (%v)", name, err)}, nil
		}
	}
	for _, id := range strings.Split(d.cfg.Runs, ",") {
		if id == "" {
			continue
		}
		if _, err := d.runTags(ctx, strings.TrimSpace(id)); err != nil {
			return &backend.CheckHealthResult{Status: backend.HealthStatusError, Message: fmt.Sprintf("Cannot read tags for %s (%v)", id, err)}, nil
		}
	}
	return &backend.CheckHealthResult{Status: backend.HealthStatusOk, Message: "BreakTest DB sources accessible"}, nil
}
func (d *source) QueryData(ctx context.Context, r *backend.QueryDataRequest) (*backend.QueryDataResponse, error) {
	out := backend.NewQueryDataResponse()
	replies := make([]backend.DataResponse, len(r.Queries))
	var pool errgroup.Group
	pool.SetLimit(4)
	for i, q := range r.Queries {
		pool.Go(func() error {
			f, err := d.execute(ctx, q)
			if err != nil {
				replies[i] = backend.ErrDataResponse(backend.StatusBadRequest, err.Error())
			} else if f != nil {
				replies[i].Frames = data.Frames{f}
			}
			return nil
		})
	}
	_ = pool.Wait()
	for i, q := range r.Queries {
		out.Responses[q.RefID] = replies[i]
	}
	return out, nil
}
func main() {
	if err := datasource.Manage(pluginID, newSource, datasource.ManageOpts{}); err != nil {
		panic(err)
	}
}
