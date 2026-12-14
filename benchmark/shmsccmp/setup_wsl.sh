#!/usr/bin/env bash
# Stage the repo inside the WSL2 native filesystem and build the harness.
#
# The copy exists because each matrix cell re-execs the binary twice and the
# full sweep spawns ~1000 processes; running that from /mnt/c would charge
# every exec to the drvfs translation layer. Shared-memory segments land in
# /dev/shm either way, so only the executable and the build need relocating.
set -euo pipefail

export PATH=$PATH:/usr/local/go/bin
SRC=/mnt/c/src/grpc-go-shmem
DST=$HOME/grfc/grpc-go-shmem

rm -rf "$HOME/grfc"
mkdir -p "$HOME/grfc"

echo "copying repo..."
rsync -a \
  --exclude '*.exe' \
  --exclude 'out/' \
  --exclude '__pycache__/' \
  --exclude 'results/' \
  "$SRC/" "$DST/"

cd "$DST"
echo "--- commit ---"
git rev-parse HEAD
echo "--- non-benchmark modifications (should be empty) ---"
git status --porcelain | grep -v '^?? ' | grep -v 'benchmark/' || true

echo "--- building ---"
cd benchmark/shmsccmp
go build -o grfcbench.bin ./grfcbench
./grfcbench.bin -role=cell -transport=uds -arm=fair -workload=unary \
  -payload=1024 -concurrency=1 -warmup=0.5 -duration=1 -name=wslsmoke
echo "--- shm smoke ---"
./grfcbench.bin -role=cell -transport=shm -impl=mono -arm=fair -workload=unary \
  -payload=1024 -concurrency=1 -warmup=0.5 -duration=1 -name=wslsmoke2
echo "SETUP_OK"
