# Handoff - gRFC G3 benchmarks, Go, on gRPC-Go v1.86.0

Review guide for the round that ports the SHM transport to v1.86.0, makes
the plugin the headline, aligns the benchmark definitions with .NET, and
verifies the .NET defect classes on Go (T0-T4), then the pre-freeze round 4
(G1-G12, next section). The citable measurement runs on Linux, on a
dedicated Azure VM, together with .NET; this round ran Windows smoke, then
full preview runs on the Windows VM and WSL2 ("Full preview runs" below, not
citable) which found a Windows scaling defect (finding 8).

## Round 4 - pre-freeze (G1-G12)

Transport fixes (feat/shm-v1.86, each test failed first; outputs in the
commit messages):

| | What | Commit | Tests |
|---|---|---|---|
| G1 | zero-copy receive views of abandoned streams were never freed and pinned the ring for good; freed at every retirement point (client Close(err), including a stream the server had already completed; server handleCancel; writeStatus after the handler), terminal error first, then drainAndFree | `0dfa4eda8` | `TestCancelledServerStreamFreesQueuedViews`, `TestCompletedServerStreamCancelledBeforeReadFreesViews`, `TestHandlerReturnFreesUnreadRequestViews` |
| G2 | use-after-unmap: Close unmapped while views were held; each Segment counts outstanding views and the last release performs a deferred unmap | `0dfa4eda8` | `TestTransportCloseDuringDecodeKeepsViewMapped`, `TestServerStopWithResponsesInFlight` (both faulted before) |
| G3 | an inline whole-message write could overtake the same stream's async message held by the writer; tryInlineWrite bails while protoInFlight > 0 (plugin and mono). The test's failure on Windows before the fix was a stalled connection (every Send EOF at the deadline), not a reordering seen by the server | `0dfa4eda8` | `TestClientStreamingMixedSizeOrdering` |
| G4 | no BDP estimator on SHM (both sides), then the client answers stream-0 PING and handles PONG before the stream lookup | `0dfa4eda8` | `TestBDPEstimatorSendsNoSettings` (0 PINGs), `TestIdleClientSurvivesServerKeepalive` |
| G5 | the HTTP/2 (UDS) path is stock v1.86.0 again: default pool tiers, encode, unmarshal, trInFlow and the send path (INLINE_TX only for streams that offer it); the plugin has its own pool | `d8fa96338` | root and plugin suites |
| G6 (API) | `shmsc.ListenOptions.MaxStreams`: a per-connection stream limit declared in the data segment | `0dfa4eda8` | `TestListenOptionsMaxStreams` |
| G8 (API) | `shmsc.CurrentRuntimeCounters`: largest DATA frame per direction, window growth, pre-credit, WINDOW_UPDATEs, PINGs, BDP, REFUSED_STREAM, declared limit | `0dfa4eda8` | `TestRuntimeCounters` |
| G11 | Linux eventfd waker lost wakeups: a wake for the frame writer (spaceSeq/contigSeq) was consumed by the parked H2 reader, the writer slept on an empty counter - connection deadlock (heavy ordering test hung 2 of 3 runs on Linux). One reader per side at a time, every wake broadcast to the other same-side parkers, condition checked before parking | `8a2657a03` | `TestWaitForChangeSeesChangeBeforePark` (timed out before), `TestWaitForChangeWakesFollower`, `TestWaitForChangeCloseReleasesAllParkers` |
| G11 | close notification raced SetOnClose (the reader starts first) and could be lost - grpc-go kept picking a closed transport (`-race`, `TestCloseRaceServerStop`) | `8a2657a03` | `TestNotifyCloseBeforeSetOnClose`, `TestNotifyCloseConcurrentWithSetOnClose` (0 calls before) |
| G11 | releasing the last zero-copy view published the commits deferred meanwhile without waking a writer waiting for space - a writer waiting for room for a large chunk slept on an empty ring (the remaining Linux hang, 2 of 15). Plugin and mono | `24eacd8b1` | `TestDeferredPublishWakesWaitingWriter` |

Not changed in mono (reference only, not run on Linux, decision D8): G1,
G2 and G4. Deferred by decision D7/D10: B1/B3/B4/B6, control v3, the
Windows IOCP waits (finding 8), single-stream on the wire.

**Core patches** (G5): the measured tree is `v1.86.0` plus the patches listed
in every results file's `core_patches` (`base_tag`, `core_patched`): stream
interfaces and the ct/st transport interfaces the HTTP/2 path dispatches
through, the INLINE_TX block in SendMsg (entered only for streams that offer
it), transport selection, provider hooks at connection setup, SHM fields in
Stream, the shm resolver registration, and a benchmain `Transport` stats
dimension. `benchmark/shmsccmp/udsctl` is the UDS control: one program built
against stock v1.86.0 from the module proxy (checksummed) and against this
tree, run back to back.

**Linux gate** (G11, WSL2 Ubuntu 24.04, a clean clone of the bench branch,
go1.27.4; logs in `out/gate-wsl2/`, not committed): `-race` on
internal/transport + experimental/shm, the root package and the plugin;
`GRPC_SHM_HEAVY` plugin suite x3 and experimental/shm CloseRace; c100/c1000
preflight of both models and suites (peaks: 51 threads per process, 1290
`/proc/<pid>/maps` lines, 3006 fds, at least 14 GiB of /dev/shm free);
the UDS control; `--smoke` of default, frame16k and spin with `-role=check`.
The first pass found the three defects above (fixed, each test failed
first) and two harness gaps: the official suite did not report its wake
mechanism (benchmain now prints `G3WAKE`), and the flow-control tests'
quarter-deadline bound fails under `-race` on WSL2 on round-3 code too
(5-10 s), so it applies without `-race` only. After the fixes:
`TestClientStreamingMixedSizeOrdering` 40 of 40, plugin `-race` and
`GRPC_SHM_HEAVY` x3 pass. Mono's own unit tests leave about 20
`grpc_shm_*` files in /dev/shm (mono, not measured; reported, not fixed).

**UDS control** (G5, `udsctl`, WSL2, equal arm, ABAB, 5 s x 2 per build):
tree/stock p50 is 0.81-1.24 over 16 cells (unary and streaming, 1 B -
1 MiB, c1 and c10), median about 1.0, with the two repetitions of one build
differing by 10-20% - no difference measurable on WSL2; repeat on the VM.

Harness (bench branch): equal-arm stream limit 100 on both transports, SHM
declaring it in the segment (G6, D2); explicit `-shmscSingleStream` for the
official clients model (G7); runtime evidence per repetition and
`-role=check` rule 4 (G8); host check per block - idle baseline with a
bounded wait, anchor cell, `other_busy_cores`, steal - and per-repetition
flags (G9); connect to the first completed call, MiB/s, client/server RSS,
preset descriptions (G10). Field names shared with .NET are in
`grfcbench/README.md`.

**Corrections to the preview conclusions** (go-open-mono-anomaly-is-host-load,
go-open-host-quiescence-gate): background load on the Windows VM rose from
about 1 core to about 14 during the preview and was not noticed. Re-screened
with `other_busy_cores`, every Windows repetition is above 0.5 core, with the
median rising from 1.3 (grfcbench default, 12-14) to 3 (official), 7 (spin),
10 (frame16k) and 12.5 (mono). Normalised by UDS measured in the same cell:
mono and plugin are level within about +-20%; spin does not slow unary - its
real effect is on small streaming (default arm, streaming 1 B c1: SHM/UDS
0.52 -> 0.14, i.e. speedup 1.9x -> 7.1x; the equal arm shows no effect, so
it is not stable); frame16k costs SHM about 1.1-1.2x at 16 KiB, 1.4-1.8x at
1 MiB and 4-6x at 4 MiB (unary c1). Findings 4-6 below are superseded by
these figures. Only within-cell SHM/UDS ratios may be compared across runs.

## Branches (pushed to `myfork`, no PR)

| Branch | Base | Contents |
|---|---|---|
| `feat/shm-v1.86` | tag `v1.86.0` | the port and every transport change, with tests |
| `bench/shm-v1.86-grfc-g3` | `feat/shm-v1.86` | the same transport commits plus benchmark tools, docs, results |

## Freeze (G12)

No code changes after these commits; only results and reports.

- `feat/shm-v1.86`: `24eacd8b1`
- `bench/shm-v1.86-grfc-g3`: the commit that adds this section (its full
  SHA is in the round-4 report and is what the Linux run asserts)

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

Both arms run on `v1.86.0` plus listed core patches (round 4, G5: the HTTP/2
send path, pool, codec, unmarshal and flow control are stock; the rest is
listed in `core_patches`). Tests:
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
| Streams per connection | 100 declared in every data segment (equal arm; none in the default arm) | 100 (`MaxConcurrentStreams`; none in the default arm) | aligned (round 4, D2) |
| Max DATA frame | 2^24-1 | **16384**: grpc-go's server advertises SETTINGS_MAX_FRAME_SIZE=16384, both sides send 16 KiB frames (largest seen 16384); no option exists | **not aligned** |

- Stream limit (round 4, decision D2): the equal arm limits both transports
  to 100 per connection, as .NET does; the default arm keeps library
  defaults (Go: none). Multiplexed streaming at 1000 is skipped by design.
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

**Linux check** (WSL2 Ubuntu 24.04 - not a dedicated machine; a clean `git clone` of the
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

Findings (p50; speedup = UDS p50 / SHM p50, written Nx, above 1 = SHM
faster, the convention shared with .NET; arm `default` unless noted).
Windows figures carry the host load found in round 4 (see "Corrections to
the preview conclusions" above): only within-cell ratios hold.

1. **Windows SHM collapses with many connections** (finding 8 above;
   measured 2026-12-14 11:17-11:39Z, the least loaded stretch, about 1.3
   other busy cores). Unary 1 B, clients model (N connections, one call
   each):

   | c | Windows SHM / UDS | speedup | WSL2 Linux SHM / UDS | speedup |
   |---|---|---|---|---|
   | 10 | 107 / 347 us | 3.2x | 562 / 855 us | 1.5x |
   | 100 | **2,966 / 905 us** | **0.31x** | 715 / 1,671 us | 2.3x |
   | 1000 | **44,121 / 8,915 us** | **0.20x** | 8,798 / 8,461 us | 0.96x |

   Same in the official harness (Windows clients c100: SHM 8.0 ms vs UDS
   0.63 ms, 0.08x; Linux: 0.95 vs 0.73 ms, 0.77x). The signature is waiting,
   not work: at c100 the SHM run used 35% of the machine (5.6 busy cores)
   against 86% for UDS, with three identical repetitions
   (2,963/2,973/2,966 us). Multiplexed (one connection) does not show it
   (c1000: 0.70x).
2. **Linux (WSL2): SHM is faster than UDS almost everywhere**: 1.25x-5x
   across payloads and concurrency, both models, with lower CPU per call
   (e.g. unary 1 MiB c10 clients 3.2 vs 9.0 ms, 3.1 vs 8.2 ms CPU/call); about
   level at clients c1000 (0.9x-1.0x). One cell below 1: streaming
   multiplexed 16 KiB c100 (0.60x).
3. **Equal HTTP/2 settings do not remove the advantage** (Doug's point 2):
   with SHM on 16 KiB frames (frame16k) and UDS on the same windows (equal
   arm), Windows SHM keeps 1.3x-2.7x over UDS for 16 KiB-4 MiB (one cell
   1.03x: streaming 4 MiB c1), with lower CPU per call. These are
   within-cell ratios, so the host load does not invalidate them, but they
   were taken with 60-98% of the machine busy; Linux will tell.
4. *(superseded, see Corrections)* frame16k vs the profile's 2^24-1: the
   preview's 1.3-2.7x / 6-8.7x compared runs hours apart; normalised by UDS
   it is about 1.1-1.2x at 16 KiB, 1.4-1.8x at 1 MiB, 4-6x at 4 MiB
   (unary c1). frame16k is not a pure frame-size knob: it also skips the
   zero-copy write path.
5. *(superseded, see Corrections)* spin: the preview's "unary 10-27% slower,
   machine CPU 19% -> 45%" was host load. Normalised, spin does not change
   unary; it helps small streaming in the default arm only (streaming 1 B c1
   1.9x -> 7.1x) and is bimodal (18 us when the spin hits, ~80 us when it
   misses). Spin stays off by default.
6. *(superseded, see Corrections)* plugin vs mono: the preview's "mono 1.2-2x
   slower" was host load; normalised, they are level within about +-20%.
   Linux does not run mono (D8); the cost of the plugin boundary is
   unmeasured there.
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

**Full Linux measurement** (a dedicated Azure VM, Linux; a clean checkout of
the frozen bench commit - see "Freeze" - with `git rev-parse HEAD` asserted;
any Go >= 1.21 on PATH and network access to the Go module proxy: the driver
pins go1.27.4 with `GOTOOLCHAIN` (`--go` to change), so an upgrade of the
installed Go mid-run - which happened on the Windows VM - changes nothing;
builds on the machine). The driver asserts the system limits it needs
(free /dev/shm >= 8 GiB, `ulimit -Hn` >= 65536, `kernel.pid_max` >= 100000,
`vm.max_map_count` >= 262144, `net.core.somaxconn` >= 1024, no leftover
`grpc_shm_*` files) and stops otherwise.

```bash
# once: clone and pin (FROZEN = the bench SHA from the round-4 report / "Freeze")
FROZEN=<bench SHA>
sudo mkdir -p /srv/g3 && sudo chown "$USER" /srv/g3
git clone --branch bench/shm-v1.86-grfc-g3 https://github.com/sunqm10/grpc-go-shmem.git /srv/g3/grpc-go
git -C /srv/g3/grpc-go checkout --detach "$FROZEN"
test "$(git -C /srv/g3/grpc-go rev-parse HEAD)" = "$FROZEN" && test -z "$(git -C /srv/g3/grpc-go status --porcelain)"
ulimit -n "$(ulimit -Hn)"

# one command per preset, from the repository root, in this order
cd /srv/g3/grpc-go
bash /srv/g3/grpc-go/benchmark/shmsccmp/run_g3_matrix.sh --suites "grfcbench official" --models "multiplexed clients" --go go1.27.4 --host-note "<VM size, vCPUs, kernel, distro>"
bash /srv/g3/grpc-go/benchmark/shmsccmp/run_g3_matrix.sh --shm-profile frame16k --suites "grfcbench official" --models "multiplexed clients" --go go1.27.4 --host-note "<VM size, vCPUs, kernel, distro>"
bash /srv/g3/grpc-go/benchmark/shmsccmp/run_g3_matrix.sh --shm-profile spin --suites "grfcbench official" --models "multiplexed clients" --go go1.27.4 --host-note "<VM size, vCPUs, kernel, distro>"

# optional, before the matrix: the UDS control (stock v1.86.0 vs this tree), equal arm, ABAB
cd /srv/g3/grpc-go/benchmark/shmsccmp/udsctl
GOTOOLCHAIN=go1.27.4 go build -o /srv/g3/udsctl-stock . && GOTOOLCHAIN=go1.27.4 go build -modfile=go.tree.mod -o /srv/g3/udsctl-tree .
for w in unary streaming; do for p in 1 65536 262144 1048576; do for c in 1 10; do for b in stock tree stock tree; do
  /srv/g3/udsctl-$b -role=run -arm=equal -workload=$w -payload=$p -concurrency=$c -warmup=10 -duration=30
done; done; done; done > /srv/g3/udsctl.jsonl
```

`--impl mono` stays in the driver but is not part of the Linux plan (D8).
Durations from the Windows preview (the same cell counts; Linux per-rep
times, especially c1000 connect and teardown, may differ): default about
20.4 h, frame16k 9.8 h, spin 12.0 h, about 42 h for the three (mono would
add 3.9 h, 46 h in all), plus the per-block host check (an idle baseline of
3 s and a 12 s anchor cell per block, about 30 min per preset). The host
note must describe the machine, not assert that it was idle: the idle
baseline is measured per block.

Output under `benchmark/shmsccmp/out/g3/linux/`; copy finished files to
`results/` off the VM and commit them afterwards (committing on the VM moves
HEAD). Re-running a command resumes it. Do not run it while another
benchmark (e.g. .NET's) uses the machine.

`results/README.md` marks the 2026-11-28 Windows data (old contract, mono,
1.82 core) as history.
