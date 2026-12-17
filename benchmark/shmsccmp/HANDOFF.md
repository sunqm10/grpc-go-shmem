# Handoff - gRFC G3 benchmarks, Go, on gRPC-Go v1.86.0

Review guide for the round that ports the SHM transport to v1.86.0, makes
the plugin the headline, aligns the benchmark definitions with .NET, and
verifies the .NET defect classes on Go (T0-T4). The citable measurement runs
on bare-metal Linux together with .NET; this round ran Windows smoke, then
full preview runs on the Windows VM and WSL2 ("Full preview runs" below,
not citable) which found a Windows scaling defect (finding 8).

## Branches (pushed to `myfork`, no PR)

| Branch | Base | Contents |
|---|---|---|
| `feat/shm-v1.86` | tag `v1.86.0` | the port and every transport change, with tests |
| `bench/shm-v1.86-grfc-g3` | `feat/shm-v1.86` | the same transport commits plus benchmark tools, docs, results |

The bench branch is the transport branch plus benchmark commits, so
`git diff feat/shm-v1.86 bench/shm-v1.86-grfc-g3 -- internal plugin experimental credentials balancer *.go`
is empty. HEADs: see `git log` (the commit that adds this file is the bench
HEAD's parent or HEAD).

## T0 - version baseline

Port of the prototype (`markrussinovich/grpc-go-shmem`, forked at `4ee6ac46f`
2026-05-20, 1.82.0-dev) onto `v1.86.0`, as one port commit plus the two
earlier ordering fixes:

| Commit | |
|---|---|
| `0431e6693` | port: experimental pluggable transport API + adapter, mono SHM in `internal/transport`, `experimental/shm`, `credentials/shm`, `balancer/shm`, `plugin/shmsc`, core hooks, docs/tools |
| `ec65b6d66` | TRAILERS kept behind enqueued async DATA (from `449c96b63`) |
| `bd58304f8` | server stream retired before TRAILERS are visible (from `0514a06af`) |
| `e16e2f753` | the root module did not build on darwin/freebsd/openbsd/js (pre-existing in the prototype); fixed |

Adaptations to upstream changes between the fork point and v1.86.0
(details in `0431e6693`): `CallHdr.DoneFunc` removed upstream (#9168) - the
SHM client no longer calls it and it is dropped from the plugin API;
`processUnaryRPC`/`sendResponse` removed (#9226) - the server zero-copy path
already lives in `serverStream.SendMsg`; the client zero-copy path returns
`io.EOF` like HTTP/2 now that `clientStreamWrapper` converts it; recvBuffer
compaction counters reset in `drainAndFree`; `buf.init(pool)`.

Both arms run on the v1.86.0 core; only the transport differs. Tests:
root `go test ./...` (158 packages) pass; `plugin/shmsc` (e2e and
`TestNoInternalImports`) pass; `-race` on `internal/transport`,
`experimental/shm`, `plugin/shmsc`; `GRPC_SHM_HEAVY=1` scale/close-race tests
pass; `GOOS=darwin go vet ./...` clean. Windows.

## T1 - plugin as headline

- Every SHM headline number is `plugin/shmsc`. Mono runs as a reduced
  reference (`run_g3_matrix.sh --impl mono`: default preset, grfcbench,
  1 B/1 KiB/64 KiB/1 MiB at c1/c10).
- **Official harness over the plugin.** benchmain's body moved unchanged to
  `benchmark/benchmain/internal/harness` (git mv); `benchmain/main.go` calls
  `harness.Main()`. `harness.RegisterTransport` adds a `-transport` value.
  `benchmark/benchmain/shmsc` is a nested module whose main registers
  `shmsc` and runs the same harness. Reason: cheapest arrangement with no
  plugin dependency in the root `go.mod` and no new public grpc-go API - Go's
  internal rule is by import path, and the nested module's path is under
  `benchmark/benchmain/`. Rejected: a copy of main.go (two benchmarks to keep
  in sync), an exported harness package (public API for a benchmark).
- `shmsc.ListenWithOptions(name, ListenOptions{RingSize})` (power of two,
  >= 4096; each connection's segment is ~2 x RingSize) and
  `shmsc.WithSingleStream(resolver.Address)` (CONNECT bit 0); the engine had
  single-stream mode but the plugin never set it (`1485e55e2`).
- `shmsc.CurrentSettings()` / `shmsc.WakeSyscalls()` report the values in
  effect, read from the transport's own variables (`aab9f0c5d`, `a18f4e008`).

## T2 - matrix, arms, presets (same as .NET)

Defined in `grfcbench/README.md`; driver `run_g3_matrix.sh` mirrors
.NET's. Results fields follow .NET's `results.json`; Go additions are listed
in the README and change no shared field's meaning.

**Equal arm - what is aligned, read back from the wire** (UDS: passive
HTTP/2 frame parser on a probe connection; SHM: each process's transport
report):

| Parameter | SHM/H2-1 (Go plugin) | UDS equal | |
|---|---|---|---|
| Stream window | 32 MiB | 32 MiB, both directions | aligned |
| Connection window | 2^31-1 | 2^31-1, both directions | aligned |
| Dynamic window | none | BDP off (0 pings, 0 resizes observed) | aligned |
| HPACK dynamic table | 4096 (gRFC) | 4096 | aligned |
| Streams per connection | none declared (segment MaxStreams) | none (grpc-go default) | aligned |
| Max DATA frame | 2^24-1 | **16384**: grpc-go's server advertises SETTINGS_MAX_FRAME_SIZE=16384, both sides send 16 KiB frames (largest seen 16384); no option exists | **not aligned** |

- The .NET "100 streams per connection" is .NET's (its SHM and Kestrel); the
  gRFC makes the limit the segment's MaxStreams and Go's listener declares
  none, so Go's UDS equal arm sets no limit either. Multiplexed streaming at
  1000 is still skipped, to measure the same cells as .NET (reason recorded).
- **grpc-go finding:** turning off the BDP estimator (setting either window)
  makes UDS unary 1 B at c1 ~25-30% slower on Windows (p50 147 -> 194 us,
  interleaved 10 s rounds x3; streaming 115 -> 128 us; benchmain mean
  166 -> 202 us with either option alone). So the equal arm costs UDS small
  calls something; .NET's consistency rule 2 (UDS small c1 must agree across
  arms) is therefore informational in Go (`487674fc8`). To be confirmed on
  Linux.
- Recorded per cell: latency, rps, MB/s, process CPU per call (client +
  server), machine CPU busy % and cores, peak RSS, `connect` timings, `http2`
  per direction, ring bytes, wire max frame, spin bound, wake mechanism and
  eventfd syscalls (Linux: eventfd vs futex fallback). Top level: commit
  (40 hex), dirty, toolchain, OS, CPU, cores/threads, shm_profile, skipped,
  remeasured, blocks_started_utc, complete, leftover_segments.
- Rules: separate processes, a fresh server per repetition, SHM/UDS back to
  back per cell, 5/30/3 median, arms alternating in ~15-minute blocks with
  the order flipping, toolchain pinned (exit 4 on change), commit/arm/preset
  pinned per file, dirty tree refused, unknown `SHM_*` refused in every
  process, leftover segments listed and removed after each block.
- The official suite (benchmain) runs client and server in one process (how
  the stock harness works); it gains opt-in `-warmupTime`, `-maxMessageSize`,
  `-preconnect`, `-g3report` for the contract. Its per-call percentiles are
  invalid on Windows (`time.Now()` tick quantisation); fine on Linux.

## T3 - .NET defect classes on Go

Every item has tests; for defects the test failed before the fix (in plugin
and mono; outputs in the commit messages).

| | Verdict | Commits | Tests (plugin; mono copy alongside) |
|---|---|---|---|
| a. close / GOAWAY | **6 defects fixed**: in-flight calls hung past their deadline (drain swallowed the close error); failed `Unknown` not `Unavailable`; GracefulStop killed in-flight calls; calls spun after GOAWAY; last TRAILERS lost at drain end; GOAWAY Last-Stream-ID always 0 and ignored. Now: Unavailable within ~2 ms on Stop; above Last-Stream-ID = unprocessed; ring/segment closed without GOAWAY = unknown | `885b5fa09`, `a8c9d5d71` | `shutdown_test.go`, `TestRingClosedWithoutGoAwayIsUnknown` |
| b. DATA <= send window | no frame ever exceeded the window (.NET's D2 absent). **3 other defects fixed**: BDP sample overflowed the conn window past 2^31-1; window options applied on one side only (no SETTINGS) hung/cancelled calls - SHM now ignores grpc window options (profile fixed, gRFC "MUST NOT override"); zero-copy receive views pinned a blocked ring (deadlock ~1/20 runs) | `f829016e7`, `7a604e40f`, `5ec23d6f1` (`f4dec84d8` test hooks) | `TestFlowControl*`, `TestSendAllThenReadWithinWindow` |
| c. exchange lock | **defect fixed**: control-ring views built before the lock, so waiting dialers re-read the previous ACCEPT - 31 of 32 concurrent clients mapped `conn_1`, process crashes. Verified: 32 in one process, 4 processes x 8 at one instant, listener never holds the lock, lock released on failure; Windows `LockFileEx` whole range, Linux `flock` | `da2212e1f` | `ctl_exchange_test.go`, `concurrent_dial_test.go` |
| d. stream limit | **defects fixed**: REFUSED_STREAM was never sent (excess stream got UNAVAILABLE trailers + a GOAWAY draining the connection); unprocessed never signalled; cancelled slot freed before its RST was written. Now RST_STREAM(REFUSED_STREAM), `ClientStream.Unprocessed()` -> grpc-go's transparent retry; the transport replays nothing | `a8c9d5d71` | `unprocessed_test.go`, `streamlimit_test.go` |
| e. queueing > 100 | no defect: one wake per freed slot, FIFO among parked waiters. By default nothing queues (no declared limit). c1000 unary 1 B, one connection: SHM p50 13.2 ms vs UDS 9.2 ms; with a 100 limit declared both queue: SHM 10.4 vs UDS 11.3 ms | `670b9e828` | `TestStreamQuotaWakesOneWaiterPerFreedSlot`, `TestScaleMultiplexedC1000` |
| f. connect cost | **2 defects fixed**: Accept serialized and blocked up to 5 s by a slow client; in-process dialers polled the lock every 5 ms. 1/10/100/1000 concurrent: 22 ms / 46 ms / 306 ms / 2.6 s (UDS 1 ms / 2-3 ms / 14-25 ms / 164 ms; before: 1000 took 11.3 s). Per connection: 10 goroutines, 18.7 handles (UDS 8, 6.9); ~7-8 ms of one dial is antivirus on-access scanning of the new segment file | `37a135092`, `a95582db6` | `TestAcceptedClientThatNeverMapsDoesNotBlockNextDial`, `TestControlLockInProcessHandOff`, `TestScaleConnectionSetup` |
| g. spin | no defect: spin off by default; a parked frame causes 0 writer wakes/s (.NET was ~1.05 M/s) | `8e4476ff5` | `TestSpinIsOffByDefault`, `TestParkedFrameDoesNotSpinWriter` |
| h. zero-length | no defect: unary and every streaming shape, both directions, multiplexed and single-stream | `9b50b2ce9` | `TestZeroLengthMessages` |
| i. ordering | **new defect fixed**: the inline write path drained the writer's channel, reordering a stream's messages (server saw `0 1 2 3 5 6 7 4`). Both earlier fixes re-proven by reverting them | `044851d1d` | `ordering_test.go` |
| j. close races / leaks | **fixed** via (a) and (c); 20-200 connections torn down by server Stop or all clients at once: every call Unavailable within 33-143 ms, goroutines/handles/fds flat, no segment files | `7c30cd21b` (tests) | `closerace_test.go`, `TestCloseRaceHeavy` |
| k. SHM/H2-1 profile | the BDP estimator never sends SETTINGS (verified both directions). On SHM it sends one conn WINDOW_UPDATE (its double credit fixed, see b) and one PING per side; the client never acks PINGs and drops PING ACKs, so it never completes a sample | `f829016e7` | `TestBDPEstimatorSendsNoSettings` |

**Found, reported, not fixed** (each needs a decision or is out of scope):

1. SHM now silently ignores `grpc.WithInitialWindowSize`/`InitialWindowSize`
   etc. (b). The gRFC prefers reporting an incompatible option as
   unsupported; failing the dial/serve is the alternative.
2. A server's `grpc.MaxConcurrentStreams` cannot reach SHM clients (the
   segment header is written at Accept, before server options exist).
   Excess streams are refused and retried once; a listener-level limit
   (e.g. `ListenOptions.MaxStreams`) would let clients queue instead.
3. "No declared limit" is written as 0xFFFFFFFF; the gRFC encodes it as 0.
4. A received SETTINGS frame is silently skipped; the gRFC says connection
   PROTOCOL_ERROR.
5. The client never acks PING: a server with keepalive enforcement would
   close idle healthy connections (not tested). Fixing it starts the BDP
   estimator, which would then change windows without the peer's grant -
   handle that first.
6. Receivers grant window credit when a message header is parsed, not when
   the application reads, so stream flow control does not bound unread
   memory.
7. Control wire is v2 (no nonce): a cancelled dial is noticed only at the
   setup deadline + 1 s drain, and a listener stalled past that can hand a
   late ACCEPT to the next client; clients (not the listener) create
   `.lock`. v3 fixes both.
8. **Windows: SHM does not scale with many connections** (found in the
   full preview run, see below). Every data-path wait is a blocking
   `windows.WaitForSingleObject` (`engine/shm_event_windows.go`), outside
   Go's netpoller, so each waiting connection holds an OS thread and P
   hand-off goes through sysmon. Linux waits on eventfd through netpoll and
   scales. Fix direction: put the Windows waits on the runtime's IOCP
   (e.g. `RegisterWaitForSingleObject` posting to a completion port, or one
   waiter thread multiplexing a connection set with `WaitForMultipleObjects`).

## New environment variables and switches

| Name | Where | Meaning |
|---|---|---|
| `SHM_SPIN_ITERS=N` | plugin, env, read at start-up | adaptive pre-wait spin bound; unset/0 = no spin (default) |
| `SHM_MAX_FRAME_SIZE=N` | plugin, env | DATA frame cap, [16384, 2^24-1]; anything but 2^24-1 is outside the profile |
| `shmsc.ListenWithOptions`, `ListenOptions{RingSize}` | plugin API | ring per direction |
| `shmsc.WithSingleStream` | plugin API | single-stream mode for an address |
| `shmsc.CurrentSettings`, `Settings`, `WakeSyscalls` | plugin API (experimental) | effective settings / eventfd counters |
| `CallHdr.DoneFunc` | experimental/transport/client | **removed** (no producer since v1.86) |
| `GRPC_SHM_HEAVY=1` | tests | run scale / multi-process / heavy close-race tests |
| `-transport=shmsc`, `-shmscRingBytes` | `benchmark/benchmain/shmsc` | benchmain over the plugin |
| `-initialWindowSize`, `-initialConnWindowSize`, `-maxConcurrentStreams`, `-maxMessageSize`, `-warmupTime`, `-preconnect`, `-g3report` | benchmain | opt-in; defaults unchanged |
| `harness.RegisterTransport` | `benchmark/benchmain/internal/harness` | add a transport from a nested module |
| `--shm-profile`, `--smoke`, `--impl`, `--suites`, `--models`, `--os-label`, `--host-note`, `--remeasure`/`--reason`, `--go` | `run_g3_matrix.sh` | see the script header |
| `-role=block\|cell\|server\|check\|remeasure\|settings\|preset` | grfcbench | see `grfcbench/main.go` |

## T4 - smoke, Linux, docs

**Windows smoke** (`--smoke`, clean tree at `983d8c5a9`; the later commit
changed only the checker): presets default, spin, frame16k and `--impl mono`,
both suites (mono: grfcbench), both arms, both models, unary and streaming,
the preset's first payload, c1 and c10, 1 s/2 s/1 rep. 14 files, 16 cells
each, 0 failed calls, 0 leftover segments, `dirty: false`, every run has
http2, connect, wire max frame, machine CPU; `shm_profile` correct
(frame16k `in_shm_h2_profile: false`). Consistency: SHM agreed across arms
everywhere; UDS multiplexed vs clients within 1-3%; rule 2 informational
(see T2). The commit guard was exercised: a log from an older commit made
the block stop (exit 4). c100/c1000 cells were run separately: all
complete, 0 failures.

**Linux check** (WSL2 Ubuntu 24.04 - not bare metal; a clean `git clone` of the
bench branch at `487674fc8`, Go 1.27.4 fetched by `GOTOOLCHAIN`, built on
Linux): both binaries build and vet; `--smoke` runs both suites end to end,
8 files x 16 cells, 0 failed calls, 0 leftover segments, `/dev/shm` empty
afterwards; every SHM cell records `wake.observed = eventfd` (no futex
fallback). grfcbench consistency: 0 flagged, and the Windows grpc-go BDP
effect on UDS unary did not reach 20% here. Official suite: rule 3 flagged
UDS streaming 1 B c1 (multiplexed 52 us vs clients 40 us) and the
informational rule 2 showed default 190 us vs equal 52 us for the same cell -
2 s single repetitions of an in-process harness under WSL2, so not
conclusive; watch this cell in the full run.

## Full preview runs (2026-12-14 to 12-17) - not citable

Data in `results/2026-12-preview/` (see its README). Same driver and
contract as the citable run; the host is an Azure VM (EPYC 7763, 8 cores /
16 threads) and, for Linux, WSL2 nested inside it.

- **Windows**: presets default, spin, frame16k (both suites, both arms) and
  `--impl mono`: 14 files, every cell, ~4,300 repetitions, 0 failed calls,
  0 leftover segments, clean tree, go1.27.4.
- **WSL2 Linux**: default preset (both suites, both arms): every cell, 0
  failed calls, 0 leftover segments; `wake.observed = eventfd` everywhere
  with non-zero eventfd syscall counts. spin/frame16k/mono were not run on
  WSL2 (stopped by decision: nested virtualization, the Linux VM run redoes
  them).
- Incidents, all handled by the driver's guards: WinGet upgraded the
  installed Go 1.27.4 -> 1.27.5 mid-run; the toolchain check stopped the run
  (no mixed data) and the driver now pins Go (`--go`, `44c0df882`). A host
  reboot split the WSL2 run; eight cells measured before it ran ~35% slower
  for both transports and were re-measured in both arms (`remeasured`).
  The re-measurement came out in between (multiplexed c1 UDS 698 -> 587 us;
  the same single-connection case in the clients model measured 449 us a
  day earlier): the nested VM drifts 20-35% over hours, so the check still
  flags those c1 pairs. SHM/UDS ratios, measured back to back within a
  cell, are stable across the drift (c1: 0.72 multiplexed, 0.69 clients) -
  read the WSL2 data as ratios, not absolute values.

Findings (p50, SHM/UDS ratio < 1 = SHM faster; arm `default` unless noted):

1. **Windows SHM collapses with many connections** (finding 8 above).
   Unary 1 B, clients model (N connections, one call each):

   | c | Windows SHM / UDS | WSL2 Linux SHM / UDS |
   |---|---|---|
   | 10 | 107 / 347 us (0.31) | 562 / 855 us (0.66) |
   | 100 | **2,966 / 905 us (3.28)** | 715 / 1,671 us (0.43) |
   | 1000 | **44,121 / 8,915 us (4.95)** | 8,798 / 8,461 us (1.04) |

   Same in the official harness (Windows clients c100: SHM 8.0 ms vs UDS
   0.63 ms; Linux: 0.95 vs 0.73 ms). The signature is waiting, not work:
   at c100 the SHM run used 35% of the machine (5.6 busy cores) against
   86% for UDS, with three identical repetitions (2,963/2,973/2,966 us).
   Multiplexed (one connection) does not show it (c1000: 1.42).
2. **Linux: SHM is faster than UDS almost everywhere**: 0.2-0.8 across
   payloads and concurrency, both models, with lower CPU per call (e.g.
   unary 1 MiB c10 clients 3.2 vs 9.0 ms, 3.1 vs 8.2 ms CPU/call); parity at
   clients c1000 (1.0-1.1). One cell above 1: streaming multiplexed 16 KiB
   c100 (1.68).
3. **Equal HTTP/2 settings do not remove the advantage** (Doug's point 2):
   with SHM on 16 KiB frames (frame16k) and UDS on the same windows (equal
   arm), Windows SHM stays at 0.37-0.78 of UDS for 16 KiB-4 MiB (one cell
   0.97: streaming 4 MiB c1), with lower CPU per call.
4. **The large frame matters for large messages**: frame16k vs the
   profile's 2^24-1 costs SHM 1.3-2.7x at 16 KiB-1 MiB and 6-8.7x at 4 MiB
   (c1), plus more CPU.
5. **Spin should stay off** (Doug's point 5): `SHM_SPIN_ITERS=2000` makes
   unary 10-27% slower and doubles machine CPU at c1 (19% -> 45%); it helps
   only small streaming at c10-c100 (0.5-0.9x) at 95-100% machine CPU, and it is
   bimodal per process pair (streaming c1: 18 us when the spin hits, ~80 us
   when it misses, varying between repetitions of one cell).
6. **Plugin vs mono** (reference): mono is 1.2-2x slower than the plugin and
   uses 77-98% of the machine where the plugin uses 19-60%, with no spin
   configured in either; not investigated further (mono is reference only).
7. **grpc-go's BDP estimator** (UDS, why the equal arm pins windows):
   official harness on Linux, streaming 1 B c1: default 178 us vs equal
   59 us (UDS); on Windows unary 1 B c1 default 148 us vs equal 196 us. The
   consistency rule for it is informational in Go.
8. **Windows AF_UNIX is bimodal for 1-4 MiB streaming** (6.2 vs 10.4 ms
   between repetitions of one cell, in both arms); those UDS pairs are
   flagged by the consistency check in every Windows file and are not a
   disturbance.

Gaps found on the way: Windows wake counters are 0 (only the eventfd path
is instrumented); for `--impl mono` the `spin`/`wake` fields come from the
plugin; the official harness's Windows percentiles stay invalid.

**Full Linux measurement** (bare metal, clean tree of the bench branch, any
Go >= 1.21 on PATH; the driver pins go1.27.4 with `GOTOOLCHAIN` (`--go` to
change), so an upgrade of the installed Go mid-run - which happened on the
Windows VM, WinGet upgraded it to 1.27.5 - changes nothing; builds on the
machine):

```bash
bash benchmark/shmsccmp/run_g3_matrix.sh --host-note "<machine>"                         # default: both suites, full matrix
bash benchmark/shmsccmp/run_g3_matrix.sh --shm-profile spin --host-note "<machine>"     # spin, for comparison
bash benchmark/shmsccmp/run_g3_matrix.sh --shm-profile frame16k --host-note "<machine>" # outside the profile
bash benchmark/shmsccmp/run_g3_matrix.sh --impl mono --host-note "<machine>"           # mono reference
```

Output under `benchmark/shmsccmp/out/g3/linux/`; copy finished files to
`results/`. Re-running a command resumes it. Do not run it while another
benchmark (e.g. .NET's) uses the machine.

`results/README.md` marks the 2026-11-28 Windows data (old contract, mono,
1.82 core) as history.
