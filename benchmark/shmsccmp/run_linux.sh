#!/usr/bin/env bash
# Full contract matrix inside WSL2, both config arms.
#
# Results are written into the WSL native filesystem and copied back to the
# Windows-side results/ directory at the end, so the deliverable lands
# alongside the Windows data.
set -uo pipefail

export PATH=$PATH:/usr/local/go/bin
DST=$HOME/grfc/grpc-go-shmem/benchmark/shmsccmp
WINOUT=/mnt/c/src/grpc-go-shmem/benchmark/shmsccmp/results

cd "$DST"
mkdir -p results

NOTE="WSL2 (Ubuntu-24.04, kernel $(uname -r)) on Azure VM host, EPYC 7763, 16 logical cores visible, 31GB RAM. NOT bare metal: virtualised scheduling inflates local-transport wake-up latency."

for arm in fair tuned; do
  echo "=== arm=$arm starting $(date -Is) ==="
  ./grfcbench.bin -role=matrix -arm="$arm" -impl=mono \
    -warmup=5 -duration=30 -reps=3 \
    -only=shm,uds \
    -host-note="$NOTE" \
    -out="results/results_linux_${arm}.json" \
    -raw="results/raw_linux_${arm}.jsonl"
  echo "=== arm=$arm done $(date -Is) ==="
  # Copy back after each arm so an interruption still leaves data behind.
  mkdir -p "$WINOUT"
  cp -f results/results_linux_${arm}.json results/raw_linux_${arm}.jsonl "$WINOUT/" 2>/dev/null || true
done
echo "LINUX_MATRIX_DONE"
