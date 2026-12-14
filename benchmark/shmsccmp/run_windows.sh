#!/usr/bin/env bash
# Full contract matrix for the current platform, both config arms.
set -u
BIN="${BIN:-./grfcbench.exe}"
OUT="${OUT:-results}"
NOTE="${NOTE:-}"
mkdir -p "$OUT"
for arm in fair tuned; do
  echo "=== arm=$arm starting $(date -Is) ==="
  "$BIN" -role=matrix -arm="$arm" -impl=mono \
    -warmup=5 -duration=30 -reps=3 \
    -only=shm,uds \
    -host-note="$NOTE" \
    -out="$OUT/results_$(go env GOOS)_${arm}.json" \
    -raw="$OUT/raw_$(go env GOOS)_${arm}.jsonl"
  echo "=== arm=$arm done $(date -Is) ==="
done
