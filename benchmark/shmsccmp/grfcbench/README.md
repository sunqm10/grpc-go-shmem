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
    single-stream mode off. In the equal arm both transports limit a
    connection to 100 streams and the calls above 100 queue for a slot; in the
    default arm Go declares no limit (all N calls are concurrent streams).
    Multiplexed streaming at 1000 is skipped by design (recorded in
    `skipped`): a streaming call holds its stream for the whole run.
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
| `default` | library defaults (no stream limit declared) | grpc-go defaults: 64 KiB windows with the BDP dynamic window, no stream limit |
| `equal` (headline) | the SHM/H2-1 profile (SHM's only configuration) and a 100-stream limit declared in every data segment | grpc-go options set to the profile values where grpc-go can express them, and `MaxConcurrentStreams(100)` |

What the equal arm aligns, verified on the wire (see `http2` below):

| Parameter | SHM/H2-1 | UDS, equal arm | Aligned |
|---|---|---|---|
| Stream window | 32 MiB | 32 MiB (`InitialWindowSize`, both sides) | yes |
| Connection window | 2^31-1 | 2^31-1 (`InitialConnWindowSize`, both sides) | yes |
| Dynamic window (BDP) | none | off (setting a window disables it) | yes |
| Max DATA frame | 2^24-1 | **16384**: grpc-go's server advertises SETTINGS_MAX_FRAME_SIZE=16384 and both sides send 16 KiB frames; not configurable | **no** |
| HPACK dynamic table | 4096 | 4096 (grpc-go default) | yes |
| Streams per connection | 100 (data segment MaxStreams, `shmsc.ListenOptions.MaxStreams`; the server enforces it) | 100 (`MaxConcurrentStreams`, SETTINGS_MAX_CONCURRENT_STREAMS) | yes |

The window options are given to UDS only: the SHM transports do not apply
them (the profile fixes the windows for both peers). The stream limit is set
on both (decision D2; the default arm keeps library defaults, no limit in
Go). For SHM the listener declares it in the data segment, which is how an
SHM client learns it; the grpc server option alone cannot reach SHM clients.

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
- Host check at the start of every block: an idle baseline (3 s, no benchmark
  process running; while above 0.5 busy cores or 2% steal the block waits, at
  most `-baseline-max-wait` seconds, then measures anyway and flags its
  repetitions `baseline_wait_timeout`), then the anchor cell (equal arm, UDS
  unary 1 B c1 multiplexed, 2 s warm-up, `-anchor-duration` seconds). A block
  whose anchor p50 drifts more than 10% from the file's first anchor flags its
  repetitions `anchor_drift`. Per repetition, `other_busy_cores` =
  `system_cpu_busy_cores - cpu_us_per_op*rps/1e6` (busy cores the benchmark's
  own processes do not account for) is flagged `other_load` above 0.5, and
  steal above 2% is flagged `steal`. Compare runs (presets, implementations,
  machines) only through within-cell SHM/UDS ratios, never absolute values.
- `-role=check` rule 4 (counted): the transports did on the wire what the
  file claims - SHM no window growth, no BDP PING or update, no refused
  stream, no pre-credit where a message fits one frame; on both transports
  the largest DATA frame each direction carried is one whole message, or the
  frame cap when larger; on Linux SHM observed the eventfd wake.
- Linux: a repetition whose SHM wakes did not go through eventfd (no eventfd
  syscalls in the window; for the official suite, in the benchmain process,
  reported on its `G3WAKE` line) fails. The driver asserts the system limits the
  matrix needs before it starts (free /dev/shm >= 8 GiB, `ulimit -Hn` >=
  65536, `kernel.pid_max` >= 100000, `vm.max_map_count` >= 262144,
  `net.core.somaxconn` >= 1024, no leftover `grpc_shm_*` files).

## Results file

`out/g3/<os>/[profile-<name>/][impl-mono/]<suite>/<arm>/results.json`, rebuilt
from `results.jsonl` after every block. Top level and per-run fields follow
the .NET file (`schema grfc-g3-bench-v1`): `workload, transport,
payload_bytes, concurrency, arm, concurrency_model, connections,
shm_single_stream, warmup_s, duration_s, repetitions, latency_us{p50,p90,p99,
mean}, throughput_mb_per_s (one direction, MiB/s = 2^20 B/s), rps (calls
per second; for streaming, round trips per second), cpu_us_per_op,
rss_peak_mb, system_cpu_percent (busy, excluding steal), system_cpu_busy_cores,
ring_bytes, stream_window_bytes, max_frame_bytes, http2, connect`; top level
`skipped, remeasured, blocks_started_utc, complete, shm_profile, spin,
system_cpu_method, concurrency_models, throughput_unit, ...`.

Host evidence, shared with .NET (same names and levels): per repetition
(`repetitions_detail[]`) and per run (median; flags are the union, refused
counts the maximum) `steal_pct`, `other_busy_cores`, `baseline_busy_cores`,
`anchor_drift_pct`, `flags` (rep) / `host_flags` + `host_flagged_reps` (run),
`client_threads`, `server_threads` (peak OS threads per process in the
window; Linux), `wake {configured, observed}` (`eventfd` | `futex` |
`windows-named-event`), `refused_streams_sent`, `refused_streams_received`;
top level `quiescence` (thresholds and method) and `blocks[]` (`block, utc,
baseline_busy_cores, baseline_steal_pct, baseline_window_s,
baseline_waited_s, anchor {p50_us, reference_p50_us, drift_pct, flagged}`).

- `http2`, per direction (`client_to_server`, `server_to_client`). UDS: read
  back from the wire by a passive HTTP/2 frame parser on a probe connection
  dialled with the cell's exact options - the SETTINGS each side advertised,
  the initial connection grant, BDP pings and window resizes, and the largest
  DATA frame actually sent. SHM: the configured values from each process's
  own report (`shmsc.CurrentSettings`; there is no SETTINGS exchange) plus
  runtime evidence from each direction's receiver process
  (`shmsc.CurrentRuntimeCounters`): `largest_data_frame_sent`,
  `window_grown_bytes`, `precredit_bytes`, `window_updates_sent`,
  `bdp_pings_sent`, `bdp_updates_applied`, and
  `max_concurrent_streams_per_connection` as the client read it from the data
  segment.
- `max_frame_bytes` is the wire DATA frame limit (2^24-1 for SHM), never an
  internal chunking budget.
- `connect {mode, connections, total_ms, p50_ms, p99_ms, max_ms, measures,
  ready_total_ms, ready_p50_ms, ready_p99_ms, ready_max_ms}`: all of a cell's
  ClientConns connect at once (after a probe connection warms the server);
  each connection's time runs to the completion of its first call, an empty
  unary call (the .NET definition, see `measures`); `ready_*` stop at
  connectivity READY. Percentiles are nearest-rank (element ceil(q*n)-1).
  Not part of `latency_us`.
- `cpu_us_per_op`: client plus server process CPU per call (grfcbench); the
  one process's CPU (official). `system_cpu_percent`: busy percent of all
  logical CPUs over the measured window, excluding steal (GetSystemTimes /
  /proc/stat; `steal_pct` separately, Linux only).

Go additions (do not change the meaning of any shared field): `shm_impl`,
`impl_dirty` (anything outside `benchmark/` modified), `host_kind`,
`host_note`, `clock_resolution_ns`, `leftover_segments`, `base_tag`
(`v1.86.0`), `core_patched` and `core_patches` (what the tree changes in
grpc-go core; the HTTP/2 send path, buffer pool, codec, unmarshal and
connection flow control are stock), per run `ops`, `rss_peak_mb_client`,
`rss_peak_mb_server` (`rss_peak_mb` is their sum: lifetime peaks of fresh
processes), `wake` details (spin bound, eventfd wake/wait syscalls on both
sides during the window), `repetitions_detail`.

Ratios: speedup = UDS p50 / SHM p50, written Nx; above 1 means SHM is faster
(the convention shared with .NET).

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
