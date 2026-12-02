#!/usr/bin/env bash
# Single-client 1 MiB and 100 MiB create/get against the ten-node Compose cluster, driven from the host
# through the ports the nodes publish on 127.0.0.1:9100-9109. Uses its own compose project and its own
# throwaway credentials; only that project is ever torn down. Usage: OUT=DIR benchmarks/runDocker.sh
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
OUT="${OUT:?set OUT}"
WORK="${AEGISBENCH_WORK:-/tmp/aegisBenchWork}/docker"
mkdir -p "$OUT" "$WORK"
export COMPOSE_PROJECT_NAME=aegisfs-bench
export AEGISFS_CREDS_DIR="$WORK/creds"
AEGISFS_DEV_DIR="$AEGISFS_CREDS_DIR" AEGISFS_DEV_SANS="$(printf 'DNS:node%s,' $(seq 0 9) | sed 's/,$//')" \
  "$ROOT/scripts/devCreds.sh" >/dev/null
C="docker compose -p aegisfs-bench -f $ROOT/deploy/docker/compose.yaml"
nodes="node0 node1 node2 node3 node4 node5 node6 node7 node8 node9"
BENCH="${AEGISBENCH_BIN:-$ROOT/build-bench/aegisBench}"
BIN="${AEGISFS_BIN:-$ROOT/build-bench/aegisfs}"

fresh() {
  $C down -v >/dev/null 2>&1 || true
  $C up -d $nodes >/dev/null
  for _ in $(seq 1 90); do
    alive=$("$BIN" --tls-ca "$AEGISFS_CREDS_DIR/ca.pem" --token-file "$AEGISFS_CREDS_DIR/token" --entry 127.0.0.1:9100 listMemIds 2>/dev/null | grep -c ' ALIVE ' || true)
    [ "$alive" -eq 10 ] && break
    sleep 2
  done
  [ "$alive" -eq 10 ] || { echo "only $alive nodes alive"; exit 1; }
  sleep 5
}

trial() {  # label size ops warmup trials
  for k in $(seq 0 $(( $5 - 1 ))); do
    fresh
    echo "load before: $(sysctl -n vm.loadavg)" >> "$OUT/$1.t$k.load.txt"
    "$BENCH" --entries 127.0.0.1:9100 --out "$OUT" --tag "$1.t$k" --run-id "$1.t$k" --scratch "$WORK/scratch" \
      --size "$2" --ops "$3" --warmup "$4" --seed $((k + 1)) --tls-ca "$AEGISFS_CREDS_DIR/ca.pem" \
      --token-file "$AEGISFS_CREDS_DIR/token"
    docker stats --no-stream --format '{{.Name}} cpu={{.CPUPerc}} mem={{.MemUsage}}' >> "$OUT/$1.t$k.load.txt" || true
    echo "load after: $(sysctl -n vm.loadavg)" >> "$OUT/$1.t$k.load.txt"
    python3 "$ROOT/benchmarks/summarizeBench.py" trial "$OUT/$1.t$k.csv" > "$OUT/$1.t$k.summary.json"
  done
}

trial docker-1MiB   1048576   1000 20 3
trial docker-100MiB 104857600 5    1  5
$C down -v >/dev/null 2>&1 || true
