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
~15-minute blocks with an idle baseline and an anchor cell at the start of
each; the equal arm limits both transports to 100 streams per connection.
The tree is gRPC-Go `v1.86.0` plus the core patches each file lists in
`core_patches` (`base_tag`, `core_patched`); the HTTP/2 send path, buffer
pool, codec, unmarshal and connection flow control are stock, and
`../udsctl` measures UDS against stock v1.86.0 itself. Field names and
meanings follow the .NET `results.json`; see `../grfcbench/README.md` for the
Go additions. Ratios are speedup = UDS p50 / SHM p50, written Nx (above 1 =
SHM faster).

**No citable full-matrix data has been committed yet.** The citable
measurement runs on Linux, on a dedicated Azure VM, together with .NET (see
`../HANDOFF.md`, "Full Linux measurement", for the frozen commits and the
exact commands):

```bash
bash benchmark/shmsccmp/run_g3_matrix.sh                          # default preset, both suites
bash benchmark/shmsccmp/run_g3_matrix.sh --shm-profile frame16k   # outside the SHM/H2-1 profile
bash benchmark/shmsccmp/run_g3_matrix.sh --shm-profile spin       # spin, for comparison
```

(`--impl mono`, the in-tree implementation as a reference, stays in the
driver but is not part of the Linux plan.)

## Preview - current contract, not citable

### `2026-12-preview/`

Full runs of the current contract on the development machine, to check the
whole path end to end and to see the shape of the results before the
citable run. **Not citable**: an Azure VM and, for Linux, WSL2 nested inside
it, measured before round 4 (no host check, no runtime evidence, the UDS arm
on the pre-G5 core). Findings are in `HANDOFF.md` ("Full preview runs").

**Host load confounds the Windows files.** Background load on the VM rose
from about 1 to about 14 busy cores during the run and was not noticed. Every
Windows repetition has more than 0.5 core of load its own processes do not
account for (`system_cpu_busy_cores - cpu_us_per_op*rps/1e6`); the median
rose from 1.3 cores (grfcbench default, 2026-12-14) to 3 (official), 7
(spin), 10 (frame16k) and 12.5 (mono). Compare these files only through
SHM/UDS ratios within a cell, never absolute values across files: the
preview's spin, frame16k and mono conclusions drawn across files were wrong
(corrected in `HANDOFF.md`). The WSL2 guest reports a median of 0.08 such
cores because it cannot see the host's load at all.

| Directory | Host | Commit | Contents |
|---|---|---|---|
| `windows/` | Azure VM, EPYC 7763, 8 cores / 16 threads, 64 GB, Windows 11 26300 (`host_kind: vm`) | `5dea67b6b` (default preset, spin grfcbench), `44c0df882` (spin official, frame16k, mono) - the two differ only in the driver script | presets default, spin, frame16k: both suites, both arms; `impl-mono/` (grfcbench); 14 files, every cell, 0 failed calls, 0 leftover segments |
| `wsl2-linux/` | WSL2 Ubuntu 24.04 on that VM (`host_kind: wsl2`) - nested virtualization: every wake costs several times bare metal, absolute numbers are ~3x Windows for both transports | `44c0df882` | default preset only: both suites, both arms; every cell, 0 failed calls, 0 leftover segments |

Notes:
- `impl-mono/` reports `complete: false` although all 64 runs of the mono
  matrix are present: the completeness check of that commit counted the
  plugin matrix (fixed in `f46ec7122`). Its `spin`/`wake` fields are the
  plugin's report, not mono's (both are no-spin there).
- `wsl2-linux/grfcbench/*`: eight cells (unary 1 B and 1 KiB, multiplexed,
  c1-c1000) were measured before a host reboot and re-measured afterwards in
  both arms; see `remeasured` in each file. The nested VM drifts 20-35% over
  hours, so use SHM/UDS ratios (measured back to back within a cell), not
  absolute values.
- Each directory holds `results.json` (aggregated) and `results.jsonl` (the
  repetition log it was computed from).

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
