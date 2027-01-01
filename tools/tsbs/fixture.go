package main

import (
	"bufio"
	"crypto/sha256"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
)

var makeFixture = flag.String("make-fixture", "", "generate a reusable TSBS reference and compressed line protocol")
var fixture = flag.String("fixture", "", "reuse a previously generated fixture")

type manifest struct {
	Scale  int
	Seed   int64
	Tags   [][]any
	Values string
	LP     string
}

func saveFixture(prefix string) {
	cmd := exec.Command("zstd", "-1", "-T2", "-q", "-o", prefix+".lp.zst")
	pipe, w, e := os.Pipe()
	check(e)
	cmd.Stdin = pipe
	cmd.Stderr = os.Stderr
	check(cmd.Start())
	pipe.Close()
	ref := generate(w)
	check(w.Close())
	check(cmd.Wait())
	f, e := os.OpenFile(prefix+".ref", os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	check(e)
	h := sha256.New()
	b := bufio.NewWriterSize(io.MultiWriter(f, h), 1<<20)
	for i := range ref.values {
		_, e = b.Write(ref.values[i][:])
		check(e)
	}
	check(b.Flush())
	check(f.Close())
	m := manifest{*scale, *seed, ref.tags, fmt.Sprintf("%x", h.Sum(nil)), ref.fingerprint}
	check(os.WriteFile(prefix+".json", encode(m), 0600))
}
func useFixture(prefix string) {
	data, e := os.ReadFile(prefix + ".json")
	check(e)
	var m manifest
	check(json.Unmarshal(data, &m))
	if m.Scale != *scale || m.Seed != *seed || len(m.Tags) != *scale {
		panic("fixture mismatch")
	}
	ref := &reference{tags: m.Tags, values: make([][10]byte, 8640**scale)}
	f, e := os.Open(prefix + ".ref")
	check(e)
	defer f.Close()
	h := sha256.New()
	b := bufio.NewReaderSize(io.TeeReader(f, h), 1<<20)
	for i := range ref.values {
		_, e = io.ReadFull(b, ref.values[i][:])
		check(e)
	}
	if fmt.Sprintf("%x", h.Sum(nil)) != m.Values {
		panic("reference mismatch")
	}
	report(object{"fixture_sha256": m.LP})
	if *readOnly {
		run(ref)
		return
	}
	if *peer == "clickhouse" || *peer == "timescale" {
		peerLoad(nil, ref)
	} else {
		cmd := exec.Command("zstd", "-dq", "-c", prefix+".lp.zst")
		pipe, w, e := os.Pipe()
		check(e)
		cmd.Stdout = w
		cmd.Stderr = os.Stderr
		check(cmd.Start())
		w.Close()
		defer pipe.Close()
		if *peer != "" {
			peerLoad(pipe, ref)
		} else {
			load(pipe, ref)
		}
		check(cmd.Wait())
	}
	run(ref)
}
