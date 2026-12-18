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

func hasArg(args []string, a string) bool {
	for _, x := range args {
		if x == a {
			return true
		}
	}
	return false
}

// The official suite must tell multiplexed c1 from clients c1: they pass
// benchmain the same calls and connections, so single-stream mode is an
// explicit flag, set for the clients model only (go-claims-02).
func TestOfficialArgsSingleStreamOnlyForClients(t *testing.T) {
	mux := cellConfig{Transport: transportSHM, Impl: implPlugin, Arm: armDefault, Model: modelMultiplexed, Workload: "unary", Payload: 1, Concurrency: 1}
	cli := mux
	cli.Model = modelClients
	am, ac := officialArgs(mux, "r.gob"), officialArgs(cli, "r.gob")
	if hasArg(am, "-shmscSingleStream") {
		t.Errorf("multiplexed c1 args request single-stream: %v", am)
	}
	if !hasArg(ac, "-shmscSingleStream") {
		t.Errorf("clients c1 args do not request single-stream: %v", ac)
	}
	uds := cli
	uds.Transport = transportUDS
	if hasArg(officialArgs(uds, "r.gob"), "-shmscSingleStream") {
		t.Errorf("UDS args carry an shmsc flag")
	}
}

// The equal arm limits both transports to 100 streams per connection; the
// default arm keeps benchmain's own limit (decision D2).
func TestOfficialArgsEqualArmStreamLimit(t *testing.T) {
	for _, tr := range []string{transportSHM, transportUDS} {
		c := cellConfig{Transport: tr, Impl: implPlugin, Arm: armEqual, Model: modelMultiplexed, Workload: "unary", Payload: 1, Concurrency: 1000}
		if !hasArg(officialArgs(c, "r.gob"), "-maxConcurrentStreams=100") {
			t.Errorf("%s equal arm: no -maxConcurrentStreams=100", tr)
		}
		c.Arm = armDefault
		for _, a := range officialArgs(c, "r.gob") {
			if strings.HasPrefix(a, "-maxConcurrentStreams") {
				t.Errorf("%s default arm passes %s", tr, a)
			}
		}
	}
	if shmListenerMaxStreams(armEqual) != 100 || shmListenerMaxStreams(armDefault) != 0 {
		t.Errorf("SHM listener stream limit: equal %d, default %d; want 100 and 0", shmListenerMaxStreams(armEqual), shmListenerMaxStreams(armDefault))
	}
}

// Rule 4's frame-size expectation.
func TestRuntimeViolationsFrameSize(t *testing.T) {
	mk := func(tr string, payload int, largest, capf float64) run {
		d := map[string]any{"max_frame": capf, "largest_data_frame_sent": largest}
		return run{Transport: tr, PayloadBytes: payload, HTTP2: map[string]any{"client_to_server": d, "server_to_client": d}, Wake: map[string]any{"observed": "eventfd"}}
	}
	if v := runtimeViolations(mk(transportSHM, 65536, 65553, 1<<24-1), "linux"); len(v) != 0 {
		t.Errorf("whole 64 KiB message flagged: %v", v)
	}
	if v := runtimeViolations(mk(transportSHM, 65536, 16384, 16384), "linux"); len(v) != 0 {
		t.Errorf("frame16k cap flagged: %v", v)
	}
	if v := runtimeViolations(mk(transportSHM, 65536, 16384, 1<<24-1), "linux"); len(v) == 0 {
		t.Errorf("a split 64 KiB message under the profile cap was not flagged")
	}
	if v := runtimeViolations(mk(transportUDS, 1, 14, 16384), "linux"); len(v) != 0 {
		t.Errorf("1 B UDS message flagged: %v", v)
	}
	r := mk(transportSHM, 1, 14, 1<<24-1)
	r.Wake = map[string]any{"observed": "futex"}
	if v := runtimeViolations(r, "linux"); len(v) == 0 {
		t.Errorf("Linux SHM on futex was not flagged")
	}
}
