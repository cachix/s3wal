#!/usr/bin/env bash
# Loop complete, audited rounds so the test oracle and disk stay bounded.
set -euo pipefail
duration=${1:-28800}
[[ $duration =~ ^[1-9][0-9]*$ ]] || { echo "expected positive seconds" >&2; exit 2; }
export S3WAL_SOAK_SECONDS=${S3WAL_SOAK_SECONDS:-120}
export S3WAL_BENCH_RTT_MS=${S3WAL_BENCH_RTT_MS:-5}
start=$SECONDS
round=0
while (( SECONDS - start < duration )); do
    round=$((round + 1))
    echo "round=$round elapsed_seconds=$((SECONDS - start))"
    bash benchmarks/rustfs.sh cargo test --locked --features test-support --test s3 keyed_writer_soak -- --ignored --nocapture
done
