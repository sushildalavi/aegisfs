#!/usr/bin/env bash
# The full measurement matrix. Usage: OUT=/path/to/results benchmarks/runAuditMatrix.sh [section ...]
# Sections: size tls small conc rep dist mixed. Build first:
#   cmake -S . -B build-bench -G Ninja -DCMAKE_BUILD_TYPE=RelWithDebInfo -DAEGISFS_BUILD_BENCH=ON && cmake --build build-bench
set -u
OUT="${OUT:?set OUT}"
R="python3 $(dirname "$0")/runBench.py --out $OUT"
sections="${*:-size tls small conc rep dist mixed}"
has() { [[ " $sections " == *" $1 "* ]]; }

if has size; then   # 1: cluster size x file size, rf=3, one client
  for n in 3 5 10; do
    $R --label size-n$n-1KiB   --nodes $n --size 1024      --ops 1000 --warmup 50 --trials 3
    $R --label size-n$n-1MiB   --nodes $n --size 1048576   --ops 1000 --warmup 20 --trials 3
    $R --label size-n$n-10MiB  --nodes $n --size 10485760  --ops 20   --warmup 3  --trials 5
    $R --label size-n$n-100MiB --nodes $n --size 104857600 --ops 5    --warmup 1  --trials 5
  done
fi
if has tls; then    # TLS and token off, 5 nodes, same parameters
  $R --insecure --label tlsoff-n5-1KiB   --nodes 5 --size 1024      --ops 1000 --warmup 50 --trials 3
  $R --insecure --label tlsoff-n5-1MiB   --nodes 5 --size 1048576   --ops 1000 --warmup 20 --trials 3
  $R --insecure --label tlsoff-n5-10MiB  --nodes 5 --size 10485760  --ops 20   --warmup 3  --trials 5
  $R --insecure --label tlsoff-n5-100MiB --nodes 5 --size 104857600 --ops 5    --warmup 1  --trials 5
fi
if has small; then  # 2: small files, 5 nodes
  $R --label small-c1  --nodes 5 --size 1024 --clients 1  --ops 1000 --warmup 50 --trials 3 --spread
  $R --label small-c16 --nodes 5 --size 1024 --clients 16 --ops 1000 --warmup 50 --trials 3 --spread
fi
if has conc; then   # 3: concurrent clients, 5 nodes, entries round-robin
  for c in 1 2 4 8 16 32; do
    $R --label conc-c$c-1MiB --nodes 5 --size 1048576 --clients $c --ops $(( 512 / c > 16 ? 512 / c : 16 )) --warmup 5 --trials 3 --spread
  done
  for c in 1 2 4 8; do
    $R --label conc-c$c-100MiB --nodes 5 --size 104857600 --clients $c --ops 4 --warmup 1 --trials 5 --spread
  done
fi
if has rep; then    # 4: rf=1 vs rf=3, 5 nodes, one client
  for rf in 1 3; do
    $R --label rep-rf$rf-1MiB   --nodes 5 --rf $rf --size 1048576   --ops 1000 --warmup 20 --trials 3
    $R --label rep-rf$rf-100MiB --nodes 5 --rf $rf --size 104857600 --ops 5    --warmup 1  --trials 5
  done
fi
if has dist; then   # 5: distribution, 10 nodes, 2000 files
  $R --label dist-n10 --nodes 10 --mode logUniform --ops 2000 --warmup 0 --trials 1 --post-listing
fi
if has mixed; then  # mixed small-file workload, 5 nodes, 30 s
  $R --label mixed-c1  --nodes 5 --mode mixed --clients 1  --duration 30 --warmup 20 --trials 3 --spread
  $R --label mixed-c16 --nodes 5 --mode mixed --clients 16 --duration 30 --warmup 20 --trials 3 --spread
fi
