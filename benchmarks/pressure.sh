#!/usr/bin/env bash
# Run the WAL clients, competing readers and a disposable RustFS process
# on the same pair of Linux CPUs. Build outside the measured workload.
set -euo pipefail
export S3WAL_SOAK_PRESSURE=1
export S3WAL_SOAK_WRITERS=32
export S3WAL_SOAK_SECONDS=${S3WAL_SOAK_SECONDS:-120}
cpus=$(python3 - <<'PY'
import os
allowed = sorted(os.sched_getaffinity(0))
if len(allowed) < 2:
    raise SystemExit("need at least two allowed CPUs")
print(f"{allowed[0]},{allowed[len(allowed)//2]}")
PY
)
binary=$(cargo test --locked --features test-support --test s3 --no-run --message-format=json-render-diagnostics |
    python3 -c 'import json,sys
paths = [m["executable"] for m in map(json.loads, sys.stdin)
         if m.get("executable") and m["target"]["name"] == "s3"]
if len(paths) != 1:
    raise SystemExit("expected one s3 integration test binary")
print(paths[0])')
for ms in 5 30; do
    echo "cpus=$cpus added_rtt_ms=$ms"
    S3WAL_BENCH_RTT_MS=$ms taskset --cpu-list "$cpus" bash benchmarks/rustfs.sh \
        "$binary" keyed_writer_soak --ignored --nocapture
done
