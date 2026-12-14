#!/usr/bin/env bash
# Run the stock gRPC benchmark harness (benchmark/benchmain) over the
# gRFC G3 contract matrix and convert its output to results.json.
#
# benchmain is used as shipped: the only addition is its -transport flag.
# Things it cannot express (separate processes, timed warm-up, the "fair"
# flow-control arm, CPU/RSS) are recorded in the converted output rather
# than patched in. See grfcbench/benchmain_import.go.
#
# Payloads are run one invocation at a time because -reqSizeBytes and
# -respSizeBytes are swept as a cross product; the contract wants
# symmetric request/response sizes only.
#
# Env:
#   REPS       repetitions (default 3)
#   BENCHTIME  per-cell measured time (default 30s)
#   OUT        output directory (default results/benchmain)
#   NOTE       host note recorded in results.json
set -uo pipefail

cd "$(dirname "$0")"
ROOT=../..
REPS="${REPS:-3}"
BENCHTIME="${BENCHTIME:-30s}"
OUT="${OUT:-results/benchmain}"
NOTE="${NOTE:-}"
# 4 MiB is deliberately absent. A 4194304-byte payload plus protobuf framing
# is 4194319 bytes, which exceeds gRPC's default 4 MiB max receive message
# size, and stock benchmain exposes no flag to raise it; every transport
# fails with ResourceExhausted. The cross-process suite covers 4 MiB.
PAYLOADS="${PAYLOADS:-1 1024 16384 65536 262144 1048576}"
WORKLOADS="${WORKLOADS:-unary streaming}"
CONC="${CONC:-1,8,64}"
TRANSPORTS="${TRANSPORTS:-shm,uds}"

EXT=""
case "$(go env GOOS)" in windows) EXT=".exe" ;; esac
GOOS_NAME="$(go env GOOS)"

mkdir -p "$OUT/raw"
OUT="$(cd "$OUT" && pwd)"
BM="$OUT/benchmain$EXT"
GB="./grfcbench$EXT"
[ "$GOOS_NAME" = "linux" ] && GB="./grfcbench.bin"

( cd "$ROOT" && go build -o "$BM" ./benchmark/benchmain ) || exit 1
go build -o "$GB" ./grfcbench || exit 1

total=$(( REPS * $(echo $WORKLOADS | wc -w) * $(echo $PAYLOADS | wc -w) ))
n=0
for rep in $(seq 1 "$REPS"); do
  for wl in $WORKLOADS; do
    for p in $PAYLOADS; do
      n=$((n+1))
      f="$OUT/raw/${GOOS_NAME}_${wl}_${p}_rep${rep}.gob"
      if [ -s "$f" ]; then
        echo "[$n/$total] skip (exists) $f"
        continue
      fi
      echo "[$n/$total] rep=$rep workload=$wl payload=$p  $(date -Is)"
      "$BM" \
        -transport="$TRANSPORTS" \
        -workloads="$wl" \
        -reqSizeBytes="$p" -respSizeBytes="$p" \
        -maxConcurrentCalls="$CONC" \
        -benchtime="$BENCHTIME" \
        -latency=0s -kbps=0 -mtu=0 \
        -resultFile="$f.tmp" > "$OUT/raw/${GOOS_NAME}_${wl}_${p}_rep${rep}.txt" 2>&1
      rc=$?
      if [ $rc -eq 0 ] && [ -s "$f.tmp" ]; then
        mv "$f.tmp" "$f"
      else
        echo "    FAILED rc=$rc (see .txt)"; rm -f "$f.tmp"
      fi
    done
  done
done

# Native Windows binaries do not understand MSYS (/c/...) paths.
NATIVE_OUT="$OUT"
command -v cygpath >/dev/null 2>&1 && NATIVE_OUT="$(cygpath -m "$OUT")"
"$GB" -role=import-benchmain -in="$NATIVE_OUT/raw/${GOOS_NAME}_*.gob" \
  -host-note="$NOTE" -out="$NATIVE_OUT/results_benchmain_${GOOS_NAME}_tuned.json"
echo "BENCHMAIN_DONE"
