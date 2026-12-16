package main

import (
	"os"
	"regexp"
	"strconv"
	"strings"
	"testing"
)

// A finished mono reference run measures its reduced matrix only; the
// completeness check must count that matrix, not the plugin's.
func TestMonoRunWithEveryCellIsComplete(t *testing.T) {
	p, err := presetByName("default")
	if err != nil {
		t.Fatal(err)
	}
	var doc document
	for _, m := range contractModels {
		for _, w := range contractWorkloads {
			for _, pl := range monoPayloads {
				for _, c := range monoConcurrency {
					for _, tr := range []string{transportSHM, transportUDS} {
						doc.Runs = append(doc.Runs, run{Transport: tr, Workload: w, PayloadBytes: pl, Concurrency: c, ConcurrencyModel: m})
					}
				}
			}
		}
	}
	if got, want := len(doc.Runs), 64; got != want {
		t.Fatalf("mono matrix has %d runs, want %d", got, want)
	}
	if n := missingCells(doc, blockOpts{Impl: implMono}, p); n != 0 {
		t.Errorf("complete mono run reports %d missing cells, want 0", n)
	}
	if n := missingCells(doc, blockOpts{Impl: implPlugin}, p); n == 0 {
		t.Errorf("the same runs as a plugin run report 0 missing cells; the plugin matrix is larger")
	}
	doc.Runs = doc.Runs[1:]
	if n := missingCells(doc, blockOpts{Impl: implMono}, p); n != 1 {
		t.Errorf("mono run missing one cell reports %d missing, want 1", n)
	}
}

// The driver chooses the mono matrix; the checker must expect the same one.
func TestMonoMatrixMatchesDriver(t *testing.T) {
	b, err := os.ReadFile("../run_g3_matrix.sh")
	if err != nil {
		t.Fatal(err)
	}
	m := regexp.MustCompile(`SUITES=grfcbench; PAYLOADS="([^"]+)"; CONCURRENCY="([^"]+)"`).FindStringSubmatch(string(b))
	if m == nil {
		t.Fatal("mono matrix not found in run_g3_matrix.sh")
	}
	ints := func(s string) []int {
		var out []int
		for _, f := range strings.Fields(s) {
			n, err := strconv.Atoi(f)
			if err != nil {
				t.Fatal(err)
			}
			out = append(out, n)
		}
		return out
	}
	eq := func(a, b []int) bool {
		if len(a) != len(b) {
			return false
		}
		for i := range a {
			if a[i] != b[i] {
				return false
			}
		}
		return true
	}
	if got := ints(m[1]); !eq(got, monoPayloads) {
		t.Errorf("driver mono payloads %v, checker %v", got, monoPayloads)
	}
	if got := ints(m[2]); !eq(got, monoConcurrency) {
		t.Errorf("driver mono concurrency %v, checker %v", got, monoConcurrency)
	}
}
