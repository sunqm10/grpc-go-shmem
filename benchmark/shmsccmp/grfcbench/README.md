# grfcbench — cross-process benchmark data for gRFC G3

This command produces the benchmark data cited in the Performance section of
gRFC G3 (shared-memory transport). It exists because the in-process suite in
the parent directory cannot answer the question the gRFC asks.

## Why this is not the suite in `../`

`../bench_test.go` and `../throughput_test.go` run the client and the server
in the **same process**. `../README.md` says so itself, and notes that the
arrangement favours shared memory. The gRFC makes a claim about interprocess
cost, and a claim about interprocess cost requires independent client and
server processes — otherwise the "transport" is a copy between two goroutines
that already share an address space, which is not a configuration any
deployment can reproduce.

Every measurement this command takes puts the client and the server in
separate OS processes.

## Roles

One binary, three roles:

| Role     | What it does                                                            |
| -------- | ----------------------------------------------------------------------- |
| `matrix` | Drives the contract matrix; spawns one `cell` per repetition. Default.   |
| `cell`   | Measures one repetition of one cell; spawns its own `server`. Prints JSON. |
| `server` | Serves RPCs. Speaks a line protocol with its parent.                    |

The nesting (`matrix` → `cell` → `server`) means every repetition gets a fresh
client heap, a fresh server process and a fresh segment, so repetition
variance includes setup variance instead of hiding it.

The `cell` ↔ `server` line protocol:

```
server -> parent : READY <addr>
parent -> server : STAT
server -> parent : STAT <userSec> <sysSec> <peakRSSBytes>
parent -> server : QUIT
```

`STAT` is taken immediately before and after the measured window, which is
what lets server-side CPU be attributed to the measurement rather than to the
process lifetime. Reported `cpu_us_per_op` is the sum of both processes.

## Usage

```sh
go build -o grfcbench ./grfcbench

# Full contract matrix, one config arm:
./grfcbench -role=matrix -arm=fair -impl=mono \
    -warmup=5 -duration=30 -reps=3 -only=shm,uds \
    -out=results/results_linux_fair.json \
    -raw=results/raw_linux_fair.jsonl

# A single cell, for debugging:
./grfcbench -role=cell -transport=shm -impl=mono -arm=tuned \
    -workload=streaming -payload=65536 -concurrency=8 \
    -warmup=1 -duration=3 -name=dbg
```

`run_windows.sh` (in the parent directory) runs both arms back to back; it is
platform-neutral despite the name and works for the Linux run too.

### Resume

Every completed repetition is appended to the `-raw` JSONL file immediately
and fsynced. Re-running with the same `-raw` path skips repetitions that
already succeeded and retries ones that failed. A full sweep takes hours, so
an interrupted run must not mean starting over.

`results.json` is always derived from the JSONL log, so it can be regenerated
without re-measuring.

### Subsetting

`-payloads`, `-concurrency-list` and `-workloads` override the contract sweep.
They exist for smoke tests and for re-running a subset after a failure. A
contract-compliant run leaves them unset.

## Official harness (benchmark/benchmain)

`../run_benchmain.sh` runs the stock gRPC benchmark harness over the same
matrix (via its `-transport` flag) and converts the output with
`grfcbench -role=import-benchmain` into the same results.json shape, tagged
`"harness": "benchmark/benchmain"`. benchmain's methodology is left as
shipped; where it differs from the contract the converted file says so in
`measurement_notes` instead of the difference being patched away:

- client and server share one process (`process_model: "in_process"`);
- warm-up is 10 calls per connection, not a timed window;
- no CPU/RSS measurement (`null`);
- `tuned` arm only — benchmain has no hook for the SHM flow-control
  overrides `fair` needs;
- no 4 MiB cells — payload plus protobuf framing (4194319 B) exceeds
  gRPC's default 4 MiB receive limit, which benchmain cannot raise;
- on Windows, p50/p90/p99 are `null`: benchmain times RPCs with
  `time.Now()`, which is tick-quantised there (see below). Mean and
  throughput are kept.

## Config arms

Both arms are reported, per the shared contract. They mirror the semantics
already established by `benchmark/shmemtcp`'s `BENCH_PROFILE`:

- **fair** — every transport pinned to HTTP/2's spec-default 65535-byte
  initial window and a 16384-byte max DATA frame. SHM is held to the same
  flow-control cadence as UDS, so the comparison isolates transport mechanics
  rather than flow-control headroom.
- **tuned** — every transport keeps its own defaults: SHM its production
  32 MiB window and RFC-max frame, UDS gRPC's BDP-estimated windows. This is
  the "as shipped" comparison.

The SHM flow-control knobs are process-global and are read when a transport is
constructed, so both the client and the server process apply the arm during
startup, before any connection exists.

## Which SHM implementation

`-impl=mono` (default) measures the in-tree transport via `experimental/shm`.
`-impl=plugin` measures `plugin/shmsc`. Per `../README.md`, these are two
implementations of one transport and a gap between them is a bug rather than a
result, so headline numbers use `mono` and `plugin` serves as a regression
check.

`plugin` cannot be placed in the `fair` arm: its flow-control knobs live in
`plugin/shmsc/internal/engine`, which this module cannot import. Run the
plugin arm in `tuned` only.

## Measurement notes

These are the things that would otherwise be invisible in the numbers.

### Windows clock resolution

Go's `time.Now()` on Windows reads the interrupt-time counter, whose
granularity is the system timer tick — 15.6 ms by default. That is six orders
of magnitude coarser than a shared-memory RPC. Measured on the Windows host
used for this suite, **200,000 consecutive `time.Now()` calls produced no
non-zero delta at all**, and `time.Since` returned exactly zero for 99,999 of
100,000 samples.

A mean over a large batch survives this (the error averages out, which is why
`go test -bench` ns/op figures remain meaningful), but percentiles do not:
p50 and p90 come out as exactly `0`. The measurement path therefore uses
`QueryPerformanceCounter`, which is backed by the invariant TSC and has
sub-microsecond resolution. The resolution actually used is recorded in
`clock_resolution_ns` in the output.

On Linux no such workaround is needed; `CLOCK_MONOTONIC` is nanosecond
resolution via the vDSO.

### Latency sampling

Percentiles are computed from exact sorted samples, the same way
`benchmark/stats` computes its own, not from bucketed histograms.

A worker's sample buffer is capped. SHM at a 1-byte payload retires tens of
millions of operations in a 30-second window, so an unbounded slice is not an
option. When the buffer fills it is decimated in place — every second sample
kept, sampling stride doubled — which keeps the retained set evenly spread
over the whole window at every point in time. The alternative ("stop recording
when full") would bias the distribution toward the start of the run.

The consequence: percentiles are drawn from a uniform subsample. This is
accurate for p50/p90/p99 and will understate a rare extreme outlier. The
reported `mean` is computed from the exact total over all operations, so it is
unaffected by decimation.

### Throughput

`throughput_counts_both_directions` is always `false`. These workloads are
symmetric — an N-byte request draws an N-byte response — and only one
direction is counted, which is the conservative figure. A number that counted
both directions would be twice as large for the same work.

### Closed loop

Each worker issues its next operation only after the previous one completes.
The contract's concurrency levels describe how many operations are
outstanding, and a closed loop makes the latency samples directly
interpretable as service time at that concurrency, without a separate
arrival-rate variable.

### Provenance

`commit` pins the measured snapshot. `dirty` is the plain git status, which is
true during development because the harness itself is new code.

`impl_dirty` is the field that matters for review: it is false when nothing
outside `benchmark/` differs from the cited commit — that is, when the
transports under measurement are exactly the named snapshot. A bare `dirty`
flag is true for any run of new benchmark code and tells a reviewer nothing.

`host_kind` records bare metal vs cloud VM vs WSL2. Local-transport latency is
dominated by scheduler wake-up cost, which virtualisation changes materially,
so a WSL2 number must not be quoted as a bare-metal one.
