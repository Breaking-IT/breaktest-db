package main

import (
	"encoding/json"
	"testing"
)

func TestDictionaryAndPlainColumns(t *testing.T) {
	data := []byte(`{"columns":["time","tag"],"data":[[1000000000000000001,1000000000000000002],["a",null]],"codes":[null,"AAE="]}`)
	rows := decodeColumns(data, []string{"time", "tag"})
	if len(rows) != 2 || rows[0][0] != json.Number("1000000000000000001") || rows[0][1] != "a" || rows[1][1] != nil {
		t.Fatal(rows)
	}
}
func TestInvalidDictionary(t *testing.T) {
	for _, s := range []string{`{"columns":["a"],"data":[[1]],"codes":["AQ=="]}`, `{"columns":["b"],"data":[[1]],"codes":[null]}`, `{"columns":["a"],"data":[[1]]}`} {
		func() {
			defer func() {
				if recover() == nil {
					t.Fatal("accepted", s)
				}
			}()
			decodeColumns([]byte(s), []string{"a"})
		}()
	}
}
