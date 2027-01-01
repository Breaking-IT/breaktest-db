package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
)

func TestGrafana(t *testing.T) {
	db := fixture(t)
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/datasets/demo/sql" || r.Header.Get("Authorization") != "Bearer readonly" {
			t.Error("wrong upstream request")
			w.WriteHeader(403)
			return
		}
		var body map[string]string
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
			return
		}
		res, err := db.sql(body["sql"])
		if err != nil {
			t.Error(err)
			w.WriteHeader(400)
			return
		}
		json.NewEncoder(w).Encode(res)
	}))
	defer backend.Close()
	g := gateway{db: "demo", base: backend.URL + "/datasets/demo", token: "readonly", schema: map[string]mapping{"cpu": {Tags: []string{"host"}}}, slots: make(chan struct{}, 2)}
	for _, method := range []string{"GET", "POST"} {
		params := url.Values{"db": {"demo"}, "q": {"SHOW MEASUREMENTS; SELECT derivative(v,1s) FROM cpu GROUP BY host"}, "epoch": {"ms"}}.Encode()
		path := "/query"
		if method == "GET" {
			path += "?" + params
			params = ""
		}
		req := httptest.NewRequest(method, path, strings.NewReader(params))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req.Header.Set("Authorization", "Basic ignored")
		rec := httptest.NewRecorder()
		g.ServeHTTP(rec, req)
		var out struct{ Results []response }
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil || len(out.Results) != 2 || out.Results[1].ID != 1 || len(out.Results[1].Series) != 2 || out.Results[1].Series[0].Values[0][0] != float64(2000) {
			t.Fatal(rec.Body.String())
		}
	}
	for path, code := range map[string]int{"/ping": 204, "/write": 404, "/query?db=other&q=SHOW+MEASUREMENTS": 403, "/query?q=SELECT+v+INTO+x+FROM+cpu": 403, "/query?q=SHOW+MEASUREMENTS&epoch=wrong": 400} {
		rec := httptest.NewRecorder()
		g.ServeHTTP(rec, httptest.NewRequest("GET", path, nil))
		if rec.Code != code {
			t.Errorf("%s returned %d", path, rec.Code)
		}
	}
}
