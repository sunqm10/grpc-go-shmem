# grfcbench - gRFC G3 benchmarks, Go

Produces the Go data for gRFC G3 (shared-memory transport) with the same
matrix, arms, presets and results format as the .NET implementation
(`grpc-dotnet-shm`, `benchmark-shm/`), so the two languages can be compared
cell by cell. Drive it with `../run_g3_matrix.sh`; the roles below are its
building blocks.

## Suites

| Suite | What | Processes |
|---|---|---|
| `grfcbench` | this program | client and server in **separate** processes; every repetition is a fresh client process and a fresh server process |
| `official` | the stock gRPC-Go harness `benchmark/benchmain`, built as `benchmark/benchmain/shmsc` so it can run the plugin | one fresh benchmain process per repetition; benchmain runs client and server **in that one process** (that is how the stock harness works) |

## Matrix

- Transports: `shm` - the `plugin/shmsc` plugin (headline); `-impl=mono`
  measures the in-tree implementation (`internal/transport` via
  `experimental/shm`) as a reference for the cost of the plugin boundary -
  and `uds`.
- Workloads: unary, ping-pong streaming. Payloads 1 B, 1 KiB, 16 KiB, 64 KiB,
  256 KiB, 1 MiB, 4 MiB; at 100 and 1000 only up to 64 KiB.
- Concurrency 1, 10, 100, 1000 in two models:
  - **multiplexed**: one ClientConn, one connection, N concurrent calls; SHM
    single-stream mode off. Neither transport limits streams per connection
    in Go, so all N calls are concurrent streams. Multiplexed streaming at
    1000 is skipped (recorded in `skipped`) to match the shared contract,
    where the .NET transports limit a connection to 100 streams.
  - **clients**: N ClientConns in one client process, each with its own
    connection and one call in flight; SHM single-stream mode on
    (`shmsc.WithSingleStream`, CONNECT bit 0 = MaxStreams 1), its valid use. UDS
    also uses one connection per ClientConn. At 100 and 1000 the SHM ring is
    1 MiB per direction (`shmsc.ListenWithOptions`); the 64 MiB default would
    need 128 GiB at 1000.
  - Single-stream mode with more than one call on a connection is refused.
- 5 s warm-up, 30 s measured, 3 repetitions, median.

## Arms

| | SHM | UDS |
|---|---|---|
| `default` | library defaults | grpc-go defaults: 64 KiB windows with the BDP dynamic window |
| `equal` (headline) | the same: SHM has one configuration, the SHM/H2-1 profile | grpc-go options set to the profile values where grpc-go can express them |

What the equal arm aligns, verified on the wire (see `http2` below):

| Parameter | SHM/H2-1 | UDS, equal arm | Aligned |
|---|---|---|---|
| Stream window | 32 MiB | 32 MiB (`InitialWindowSize`, both sides) | yes |
| Connection window | 2^31-1 | 2^31-1 (`InitialConnWindowSize`, both sides) | yes |
| Dynamic window (BDP) | none | off (setting a window disables it) | yes |
| Max DATA frame | 2^24-1 | **16384**: grpc-go's server advertises SETTINGS_MAX_FRAME_SIZE=16384 and both sides send 16 KiB frames; not configurable | **no** |
| HPACK dynamic table | 4096 | 4096 (grpc-go default) | yes |
| Streams per connection | none declared (data segment MaxStreams) | none (grpc-go server default; not set) | yes |

The equal-arm options are given to UDS only. (The SHM transports ignore
grpc's window options - the profile values are fixed for both peers - but
would adopt a server stream limit.)

The 100-stream figure of the .NET implementation (its SHM transport and
Kestrel both limit a connection to 100) does not apply to Go: the shmsc
listener declares no limit, so multiplexed c100 and c1000 put every call on
the connection as a stream, on both transports. Multiplexed streaming at
1000 is still skipped, to measure the same cells as .NET.

## Presets (`shm_profiles.json`, embedded)

| Preset | Environment | Cells | In SHM/H2-1 profile |
|---|---|---|---|
| `default` | none | full matrix | yes |
| `spin` | `SHM_SPIN_ITERS=2000` | c1/c10/c100, 1 B-64 KiB | yes (wire unchanged) |
| `frame16k` | `SHM_MAX_FRAME_SIZE=16384` | 16 KiB-4 MiB, c1/c10 | **no** - a what-if for the frame size, not a deployable configuration |

The variables are read by the plugin itself at start-up
(`plugin/shmsc/internal/engine/env_config.go`). Every process (driver, client,
server) refuses any `SHM_*` variable not in its preset or with another value,
and checks through `shmsc.CurrentSettings()` that the transport applied the
preset. Each results file records `shm_profile {name, env, in_shm_h2_profile,
description}`; `-role=check` refuses to compare files of different presets.

## Measurement rules

- Arms alternate in blocks of one (model, workload, payload) group, every
  concurrency level and both transports (~15 minutes), flipping which arm goes
  first; within a cell SHM and UDS repetitions run back to back, alternating
  which goes first. (Arms measured hours apart drift 20-50% on a development
  machine.)
- `-role=check` (port of .NET's `check_consistency.py`): SHM must agree across
  the arms; UDS c1 multiplexed and clients must agree within each arm.
  Tolerance 20%. .NET's second rule (UDS 1 B/1 KiB at c1 must agree across
  the arms) is printed but not counted in Go: setting either window turns off
  grpc-go's BDP estimator, which by itself made UDS unary 1 B at c1 25-30%
  slower on Windows (147 vs 194 us, interleaved 10 s rounds; isolated with
  benchmain: either window option alone, 166 vs 202 us mean). A real effect,
  not a disturbance; to be confirmed on Linux. Flagged stretches are
  re-measured with `run_g3_matrix.sh --remeasure CELLS --reason TEXT`, which
  records the reason in `remeasured` and supersedes the earlier repetitions.
- A block refuses a log written by another toolchain (stops with exit 4),
  commit, arm, preset or implementation, and refuses a dirty tree.
- After every block the temp directory is checked for leftover segment files;
  any found are listed in `leftover_segments` and removed.

## Results file

`out/g3/<os>/[profile-<name>/][impl-mono/]<suite>/<arm>/results.json`, rebuilt
from `results.jsonl` after every block. Top level and per-run fields follow
the .NET file (`schema grfc-g3-bench-v1`): `workload, transport,
payload_bytes, concurrency, arm, concurrency_model, connections,
shm_single_stream, warmup_s, duration_s, repetitions, latency_us{p50,p90,p99,
mean}, throughput_mb_per_s (one direction, 10^6 B), rps, cpu_us_per_op,
rss_peak_mb, system_cpu_percent, system_cpu_busy_cores, ring_bytes,
stream_window_bytes, max_frame_bytes, http2, connect`; top level `skipped,
remeasured, blocks_started_utc, complete, shm_profile, spin,
system_cpu_method, concurrency_models, ...`.

- `http2`, per direction (`client_to_server`, `server_to_client`). UDS: read
  back from the wire by a passive HTTP/2 frame parser on a probe connection
  dialled with the cell's exact options - the SETTINGS each side advertised,
  the initial connection grant, BDP pings and window resizes, and the largest
  DATA frame actually sent. SHM: each process's own report
  (`shmsc.CurrentSettings`); there is no SETTINGS exchange.
- `max_frame_bytes` is the wire DATA frame limit (2^24-1 for SHM), never an
  internal chunking budget.
- `connect {mode, connections, total_ms, p50_ms, p99_ms, max_ms}`: all of a
  cell's ClientConns connect at once (after a probe connection warms the
  server); not part of `latency_us`.
- `cpu_us_per_op`: client plus server process CPU per call (grfcbench); the
  one process's CPU (official). `system_cpu_percent`: busy percent of all
  logical CPUs over the measured window (GetSystemTimes / /proc/stat).

Go additions (do not change the meaning of any shared field): `shm_impl`,
`impl_dirty` (anything outside `benchmark/` modified), `host_kind`,
`host_note`, `clock_resolution_ns`, `leftover_segments`, per run `ops`,
`wake` (configured wake mechanism, spin bound, eventfd wake/wait syscalls on
both sides during the window; on Linux `observed` says whether eventfd or the
futex fallback carried the wakes), `repetitions_detail`.

## Windows clock

Go's `time.Now()` on Windows is quantised to the timer tick; per-call samples
collapse to 0 or a whole tick. grfcbench times calls with
QueryPerformanceCounter (`clock_windows.go`, 100 ns). The stock harness uses
`time.Now()`, so its Windows percentiles are not usable (its mean and call
counts are). Linux is unaffected.

## Roles

`block`, `cell`, `server`, `check`, `remeasure`, `settings` (print the SHM
transport's settings), `preset` (print a preset field, for the driver). See
`main.go`.
