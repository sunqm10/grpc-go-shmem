#!/usr/bin/env bash
# Runs the gRFC G3 benchmark matrix for Go on this machine: the cross-process
# suite (grfcbench) and the stock harness (benchmain, built as
# benchmark/benchmain/shmsc so it can run the shmsc plugin), each over the
# default and equal arms, into
#   benchmark/shmsccmp/out/g3/<os>/[profile-<name>/][impl-mono/]{grfcbench,official}/{default,equal}/results.json
# Same matrix, arms, presets, alternation and results format as the .NET
# implementation's benchmark-shm/run_g3_matrix.sh. Works on Linux and on
# Windows (Git Bash). Every block resumes from its log, so an interrupted run
# is continued by running the same command again.
#
#   bash benchmark/shmsccmp/run_g3_matrix.sh [--shm-profile NAME] [--os-label NAME]
#        [--impl plugin|mono] [--suites "grfcbench official"] [--models "multiplexed clients"] [--smoke]
#        [--host-note TEXT] [--go go1.27.4]
#   bash benchmark/shmsccmp/run_g3_matrix.sh --remeasure CELLS --reason TEXT [same options]
#
# --go pins the Go toolchain (exported as GOTOOLCHAIN; default go1.27.4), so
#   the run does not depend on, or change with, the installed Go.
# --shm-profile picks a preset from grfcbench/shm_profiles.json (default,
#   spin, frame16k): exactly that preset's SHM_* variables are set, only the
#   cells it lists are measured, and every results file records it as
#   shm_profile. Any SHM_* variable already in the caller's environment is
#   refused.
# --impl mono measures the in-tree SHM implementation instead of the plugin,
#   as a reference for the cost of the plugin boundary: grfcbench only, the
#   default preset, payloads 1 B/1 KiB/64 KiB/1 MiB at concurrency 1 and 10.
# --smoke runs a few-minute check of the same path: the preset's first
#   payload, concurrency 1 and 10, 1 s warm-up, 2 s, one repetition, into
#   out/g3-smoke/. Not data.
# --remeasure CELLS (comma-separated, e.g. unary/1024B/c1/clients) re-runs
#   those cells in both arms as adjacent blocks after recording why (--reason)
#   in each file's remeasured field; earlier repetitions of those cells stop
#   counting.
#
# The arms ALTERNATE in blocks of one (model, workload, payload) group - every
# concurrency level, both transports, about 15 minutes - and the order flips
# every block, so both arms see the same machine. Within a cell the SHM and
# UDS repetitions run back to back. Every repetition is a fresh client
# process and a fresh server process (grfcbench) or a fresh benchmain process
# (official). The Go toolchain is recorded and checked before every block; if
# it changes the run stops. After every block leftover segment files are
# listed in the results and removed.
set -euo pipefail

OS_LABEL=$(uname -s | tr '[:upper:]' '[:lower:]' | sed 's/mingw.*/windows/;s/msys.*/windows/')
PROFILE=default
SMOKE=0
IMPL=plugin
SUITES="grfcbench official"
MODELS="multiplexed clients"
HOST_NOTE=""
REMEASURE=""
REASON=""
GO_PIN=go1.27.4
while [ $# -gt 0 ]; do
  case "$1" in
    --go) GO_PIN=$2; shift 2 ;;
    --shm-profile) PROFILE=$2; shift 2 ;;
    --os-label) OS_LABEL=$2; shift 2 ;;
    --impl) IMPL=$2; shift 2 ;;
    --suites) SUITES=$2; shift 2 ;;
    --models) MODELS=$2; shift 2 ;;
    --smoke) SMOKE=1; shift ;;
    --host-note) HOST_NOTE=$2; shift 2 ;;
    --remeasure) REMEASURE=$2; shift 2 ;;
    --reason) REASON=$2; shift 2 ;;
    *) echo "unknown argument $1" >&2; exit 2 ;;
  esac
done

HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$HERE/../.." && pwd)
cd "$ROOT"
if [ -n "$(git status --porcelain --untracked-files=no)" ]; then
  echo "refusing to measure on a dirty tree" >&2; git status --short --untracked-files=no >&2; exit 2
fi
if env | grep -q '^SHM_'; then
  echo "refusing to measure with SHM_* variables set (use --shm-profile)" >&2; env | grep '^SHM_' >&2; exit 2
fi

# Linux system limits the matrix needs (asserted, never changed here): c1000
# opens about 1000 SHM data segments of ~2 MiB plus threads and fds per
# connection on both sides; a full /dev/shm makes the transport fall back to
# a disk-backed temp dir silently.
if [ "$OS_LABEL" = linux ]; then
  limits_ok=1
  need() { if [ "$2" -lt "$3" ]; then echo "STOP: $1 is $2, need >= $3" >&2; limits_ok=0; fi; }
  need "free space in /dev/shm (MiB)" "$(df -Pm /dev/shm | awk 'NR==2{print $4}')" 8192
  need "ulimit -Hn" "$(ulimit -Hn | sed 's/unlimited/1048576/')" 65536
  need kernel.pid_max "$(cat /proc/sys/kernel/pid_max)" 100000
  need vm.max_map_count "$(cat /proc/sys/vm/max_map_count)" 262144
  need net.core.somaxconn "$(cat /proc/sys/net/core/somaxconn)" 1024
  if ls /dev/shm /tmp 2>/dev/null | grep -q '^grpc_shm_'; then
    echo "STOP: leftover grpc_shm_* files in /dev/shm or /tmp; remove them first" >&2; limits_ok=0
  fi
  [ $limits_ok = 1 ] || exit 2
  ulimit -n "$(ulimit -Hn)" 2>/dev/null || true
fi

EXE=""; [ "$OS_LABEL" = windows ] && EXE=.exe
BIN=$HERE/out/bin
mkdir -p "$BIN"
# Pin the toolchain independently of the installed Go: an installed Go was
# once upgraded by the OS package manager in the middle of a run. With an
# exact GOTOOLCHAIN the go command fetches (once) and runs that release, so
# an upgrade of the installed Go no longer changes what builds and measures.
export GOTOOLCHAIN=$GO_PIN
GOVERSION=$(go version)
echo "toolchain: $GOVERSION (pinned with GOTOOLCHAIN=$GO_PIN)"
case "$GOVERSION" in
  "go version $GO_PIN "*) ;;
  *) echo "STOP: wanted $GO_PIN, the go command reports: $GOVERSION" >&2; exit 4 ;;
esac
# Build both binaries on this OS; prove they are fresh.
STAMP=$(mktemp); sleep 1
(cd "$HERE" && go build -o "$BIN/grfcbench$EXE" ./grfcbench)
(cd "$ROOT/benchmark/benchmain/shmsc" && go build -o "$BIN/benchmain-shmsc$EXE" .)
for b in "$BIN/grfcbench$EXE" "$BIN/benchmain-shmsc$EXE"; do
  [ "$b" -nt "$STAMP" ] || { echo "stale binary after build: $b" >&2; exit 1; }
done
GB="$BIN/grfcbench$EXE"
BM="$BIN/benchmain-shmsc$EXE"
# Native Windows binaries need Windows paths.
native() { if command -v cygpath >/dev/null 2>&1; then cygpath -m "$1"; else echo "$1"; fi; }

PRESET_ENV=$("$GB" -role=preset -shm-profile="$PROFILE" -field=env) || exit 2
PRESET_OS=$("$GB" -role=preset -shm-profile="$PROFILE" -field=os)
if [ -n "$PRESET_OS" ] && ! echo " $PRESET_OS " | grep -q " $OS_LABEL "; then
  echo "SHM profile $PROFILE runs on $PRESET_OS only, not $OS_LABEL" >&2; exit 2
fi
for kv in $PRESET_ENV; do export "${kv?}"; done
echo "SHM profile $PROFILE: ${PRESET_ENV:-no SHM_* variables}"
[ "$("$GB" -role=preset -shm-profile="$PROFILE" -field=in_profile)" = yes ] || echo "NOTE: SHM profile $PROFILE is OUTSIDE the gRFC SHM/H2-1 profile"

PAYLOADS=$("$GB" -role=preset -shm-profile="$PROFILE" -field=payloads); PAYLOADS=${PAYLOADS:-1 1024 16384 65536 262144 1048576 4194304}
CONCURRENCY=$("$GB" -role=preset -shm-profile="$PROFILE" -field=concurrency); CONCURRENCY=${CONCURRENCY:-1 10 100 1000}
WARMUP=5; DURATION=30; REPS=3
# Host check at the start of every block (grfcbench -anchor-duration,
# -baseline-max-wait): an idle baseline, then the anchor cell.
ANCHOR=10; MAXWAIT=600
OUT=$HERE/out/g3/$OS_LABEL
if [ "$IMPL" = mono ]; then
  [ "$PROFILE" = default ] || { echo "--impl mono runs the default preset only" >&2; exit 2; }
  SUITES=grfcbench; PAYLOADS="1 1024 65536 1048576"; CONCURRENCY="1 10"
fi
if [ "$SMOKE" = 1 ]; then
  PAYLOADS=${PAYLOADS%% *}; CONCURRENCY="1 10"; WARMUP=1; DURATION=2; REPS=1; ANCHOR=2; MAXWAIT=30
  OUT=$HERE/out/g3-smoke/$OS_LABEL
fi
[ "$PROFILE" = default ] || OUT=$OUT/profile-$PROFILE
[ "$IMPL" = mono ] && OUT=$OUT/impl-mono
CONC_CSV=$(echo $CONCURRENCY | tr ' ' ',')
echo "commit $(git rev-parse HEAD) -> $OUT"

check_toolchain() {
  if [ "$(go version)" != "$GOVERSION" ]; then
    echo "STOP: the Go toolchain changed during the run ($(date -u +%FT%TZ)): $(go version)" >&2; exit 4
  fi
}

# Another benchmark on the machine corrupts both runs (a concurrent .NET run
# once took 44 GB and failed a whole stretch of cells). Before every block,
# wait while the .NET implementation's benchmark processes are running.
# Matched by process name AND command line, so the query (whose own command
# line contains the pattern) never counts itself.
other_benchmarks() {
  if [ "$OS_LABEL" = windows ]; then
    powershell -NoProfile -Command "@(Get-CimInstance Win32_Process | Where-Object { \$_.Name -match '^(dotnet|GrpcClient|GrpcAspNetCoreServer|RingBench|python3?|py)\.exe$' -and \$_.CommandLine -match 'GrpcClient|GrpcAspNetCoreServer|RingBench|run_official_harness' }).Count" 2>/dev/null | tr -d '\r'
  else
    ps -eo comm=,args= 2>/dev/null | awk '$1 ~ /^(dotnet|GrpcClient|GrpcAspNetCore|RingBench|python3?)$/ && /GrpcClient|GrpcAspNetCoreServer|RingBench|run_official_harness/' | wc -l
  fi
}
wait_for_idle_machine() {
  local n waited=0
  while n=$(other_benchmarks); [ "${n:-0}" -gt 0 ]; do
    [ $waited = 0 ] && echo "$(date -u +%FT%TZ) waiting: $n other benchmark process(es) running"
    waited=1; sleep 60
  done
  [ $waited = 1 ] && echo "$(date -u +%FT%TZ) machine idle again, resuming"
  return 0
}

run_block() {  # suite arm model workload payload concurrency-csv
  local suite=$1 arm=$2 model=$3 workload=$4 payload=$5 conc=$6 dir="$OUT/$1/$2"
  mkdir -p "$dir"
  wait_for_idle_machine
  check_toolchain
  echo "$(date -u +%FT%TZ) $suite $arm $model $workload ${payload}B c=$conc"
  "$GB" -role=block -suite="$suite" -arm="$arm" -model="$model" -workload="$workload" -payload="$payload" \
    -concurrency-list="$conc" -reps=$REPS -warmup=$WARMUP -duration=$DURATION -shm-profile="$PROFILE" \
    -impl="$IMPL" -official="$(native "$BM")" -host-note="$HOST_NOTE" -out="$(native "$dir/results.json")" \
    -anchor-duration=$ANCHOR -baseline-max-wait=$MAXWAIT \
    < /dev/null >> "$dir/run.log" 2>&1 \
    || { rc=$?; echo "  $suite $arm block exited $rc"; [ $rc = 4 ] && exit 4; true; }
}

if [ -n "$REMEASURE" ]; then
  [ -n "$REASON" ] || { echo "--remeasure needs --reason" >&2; exit 2; }
  for suite in $SUITES; do
    for arm in default equal; do
      dir="$OUT/$suite/$arm"; mkdir -p "$dir"
      "$GB" -role=remeasure -out="$(native "$dir/results.json")" -cells="$REMEASURE" -reason="$REASON"
    done
    flip=0
    for cell in $(echo "$REMEASURE" | tr ',' ' '); do
      IFS=/ read -r workload size conc model <<< "$cell"
      payload=${size%B}; c=${conc#c}
      if [ $flip -eq 0 ]; then arms="default equal"; else arms="equal default"; fi
      flip=$((1 - flip))
      for arm in $arms; do run_block "$suite" "$arm" "$model" "$workload" "$payload" "$c"; done
    done
  done
else
  for suite in $SUITES; do
    echo "=== $suite  $(date -u +%FT%TZ)"
    flip=0
    for model in $MODELS; do
      for workload in unary streaming; do
        for payload in $PAYLOADS; do
          if [ $flip -eq 0 ]; then arms="default equal"; else arms="equal default"; fi
          flip=$((1 - flip))
          for arm in $arms; do run_block "$suite" "$arm" "$model" "$workload" "$payload" "$CONC_CSV"; done
        done
      done
    done
  done
fi

echo "=== done $(date -u +%FT%TZ)"
for suite in $SUITES; do
  echo "--- consistency: $suite"
  "$GB" -role=check -default="$(native "$OUT/$suite/default/results.json")" \
    -equal="$(native "$OUT/$suite/equal/results.json")" | tail -1 || true
done
