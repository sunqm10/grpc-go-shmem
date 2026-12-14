# gRFC G3 benchmark results (Go)

Curated results of `benchmark/shmsccmp/run_g3_matrix.sh`. Raw run output
(logs, binaries, in-progress files) goes to `benchmark/shmsccmp/out/`, which
is not committed; finished runs are copied here.

## Current contract

Measured by `run_g3_matrix.sh` on the gRFC G3 contract shared with the .NET
implementation: transports SHM (the `plugin/shmsc` plugin, headline) and UDS;
arms `default` and `equal`; concurrency models `multiplexed` and `clients` at
1, 10, 100 and 1000; payloads 1 B-4 MiB (up to 64 KiB at 100 and 1000); SHM
presets `default`, `spin`, `frame16k`; client and server in separate
processes, 5 s warm-up, 30 s, 3 repetitions, median; both arms alternating in
~15-minute blocks; on a gRPC-Go v1.86.0 core. Field names and meanings follow
the .NET `results.json`; see `../grfcbench/README.md` for the Go additions.

**No full-matrix data has been committed yet.** The full measurement runs on
bare-metal Linux together with .NET:

```bash
bash benchmark/shmsccmp/run_g3_matrix.sh                          # default preset, both suites
bash benchmark/shmsccmp/run_g3_matrix.sh --shm-profile spin       # spin, for comparison
bash benchmark/shmsccmp/run_g3_matrix.sh --shm-profile frame16k   # outside the SHM/H2-1 profile
bash benchmark/shmsccmp/run_g3_matrix.sh --impl mono              # in-tree implementation, reference
```

Windows was smoke-tested only (`--smoke`); see `HANDOFF.md`.

## History - not citable

### `history/2026-11-28-windows-go1.82core-mono/`

Windows, Azure VM (EPYC 7763, 8 cores / 16 threads), commit `9e5e68909` of
the old branch `feat/shm-selfcontained-v2`. **Kept as history only; do not
cite it as a result.** It was measured under the previous, retired contract
and differs from the current one in every respect that matters:

| | 2026-11-28 (history) | current contract |
|---|---|---|
| gRPC-Go core | 1.82.0-dev (fork point 2026-05-20) | v1.86.0 |
| SHM headline | mono (in-tree `internal/transport`) | plugin (`plugin/shmsc`) |
| Arms | `tuned` / `fair` (fair = 65535 window, 16 KiB frame on every transport, i.e. SHM taken *off* its profile) | `default` / `equal` (SHM always on its SHM/H2-1 profile; only UDS is aligned) |
| Concurrency | 1, 8, 64, one model (N calls on one connection) | 1, 10, 100, 1000 in two models (multiplexed, clients) |
| Arm scheduling | each arm for hours on its own | arms alternating in ~15-minute blocks |
| HTTP/2 values | configured values | read back from the wire per direction |
| Machine CPU, connect time | not recorded | recorded per cell |

Further caveats recorded at the time: the VM showed large day-to-day drift
(UDS ~26% faster, SHM ~7% slower a week apart with no code change); tuned
UDS cells were bimodal from run to run (grpc-go's BDP estimator); the stock
harness's per-call percentiles were invalid on Windows (`time.Now()` is
tick-quantised there). The data was taken before and after two SHM ordering
fixes (TRAILERS overtaking DATA; stream retired after TRAILERS), which are
part of the current code.

Contents: grfcbench `results_windows_{fair,tuned}.json` with their JSONL
logs, a plugin-vs-mono regression subset (`*_tuned_plugin.*`), the stock
harness file (`official/`), and the summary written then
(`SUMMARY_windows.md`).
