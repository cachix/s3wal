# Casita publication benchmarks

Keep the 500 µs fragment interval for this workload. Across four rotations,
raising the interval saved no requests on metadata commits, individual imports
or session reuse. Grouping roots at publication time gave the largest savings.

At 500 µs, publishing the same 72 roots individually took 2,112 requests,
including 1,512 to the pin registry. Reusing the mutation session took 1,568
requests (26% fewer). Publishing six roots per conditional commit took 316
(85% fewer). Group only roots that can share a commit and acknowledgement.

The 5 ms and 20 ms cases used slightly fewer requests with competing writers.
They did not improve request counts for uncontended individual writes. At
100 ms the median metadata acknowledgement rose from 18.42 to 101.75 ms.
This was a shared machine with variable load and a loopback MinIO server
(2025-10-15). Use these timings as local observations. Cloud S3 latency
and contention can change the results.

## Results from 2026-12-15

The table shows four rounds per interval. The case names correspond to
metadata commits (`burst`), individual imports (`serial`), session reuse
(`reuse`), six roots per commit (`grouped`), and two writers (`race`).

~~~text
case      gap_us    n   p50_ms   p95_ms  WAL/rec pins/rec  HTTP/rec  HTTP/unit   units/s
burst        500   72    18.42    80.58     2.50     2.78      6.00       6.00      32.1
burst       5000   72    18.74    87.58     2.50     2.78      6.00       6.00      32.0
burst      20000   72    21.34    81.72     2.50     2.78      6.00       6.00      29.0
burst     100000   72   101.75   135.55     2.50     2.78      6.00       6.00       9.7
serial       500   72   106.31   199.68     6.50    21.00     29.33      29.33       7.2
serial      5000   72   119.01   244.15     6.50    21.00     29.33      29.33       6.7
serial     20000   72   111.58   247.69     6.50    21.00     29.33      29.33       7.0
serial    100000   72   110.21   190.66     6.50    21.00     29.33      29.33       7.0
reuse        500   72   106.01   281.91     4.61    15.33     21.78      21.78       6.3
reuse       5000   72    94.08   179.60     4.61    15.33     21.78      21.78       8.7
reuse      20000   72    85.97   230.07     4.61    15.33     21.78      21.78       9.2
reuse     100000   72    95.75   248.16     4.61    15.33     21.78      21.78       7.0
grouped      500   12   123.27   173.42     6.00    19.33     26.33       4.39      41.2
grouped     5000   12   123.03   163.83     6.00    19.00     26.00       4.33      43.3
grouped    20000   12   121.67   151.34     6.00    19.17     26.17       4.36      40.8
grouped   100000   12   124.66   354.93     6.00    19.17     26.17       4.36      37.0
race         500   32   201.31   508.92    12.12    19.69     32.81      32.81       5.1
race        5000   32   161.52   384.82    11.34    19.12     31.47      31.47       6.1
race       20000   32   160.32   379.02    11.25    19.12     31.38      31.38       5.3
race      100000   32   180.70   489.50    12.22    19.38     32.59      32.59       5.7
~~~

## Reproduce the comparison

This is an optional integration benchmark for a local Casita checkout with the
`wal3-publication` suite. It uses Casita's existing publication cases and HTTP
meter. The Rust crate itself has no Casita dependency.

The measurements used Casita at `44cfd5c5` with local changes, including
the then-untracked `benchmarks/experiments/slatedb/src/{publication,meter}.rs`.
A clean checkout of that revision alone lacks the workload. The adapter depends
on those source files and Casita's WAL API. Recheck it when those change.

Run from the s3wal repository with Rust, Python 3.11+, Bash, curl with
`--aws-sigv4` support and RustFS (`rustfs`) on PATH. The results above
were collected on MinIO before the switch to RustFS.

```sh
mkdir -p target
python3 benchmarks/casita/run.py ~/dev/casita --rounds 4 > target/casita.jsonl &&
    python3 benchmarks/casita/report.py < target/casita.jsonl
```

The runner copies the two libraries into a temporary workspace. It adapts
Casita's S3 backend to the standalone format and makes `ETag::update` and
`Storage::delete_many` public in the temporary copy so Casita can reuse them.
The driver bypasses SlateDB migration and the RPC service. It builds in release
mode, starts a loopback RustFS server with disposable credentials and data,
and uses a separate prefix per round. Each round rotates the interval order.
Cargo caches builds in `target/casita` unless `CARGO_TARGET_DIR` is set.

## What is measured

Each metadata commit inserts 16 objects. Each packed import publishes a file
tree with a 4 KiB file. A single writer publishes 18 trees individually, with
one reused mutation session, or in three groups of six. The two-writer case
times four pairs of simultaneous imports to disjoint roots. Contested updates,
retry, retention and concurrent garbage collection run separately as checks.

Each publication appends one conditional record. The report checks successful
fragment writes against publication counts. It also checks checkpoint cadence,
durable pins, identical roots and complete results. The workload reopens the
repository and verifies trees, payloads, and pin cleanup.

- Latency is time to acknowledgement per publication. Percentiles use nearest
  rank across all rounds. Grouped latency covers six roots.
- The proxy counts completed HTTP requests, including failed conditional writes
  and lease cleanup. It excludes repository opening and verification.
  WAL counts include fragment and manifest requests. Pin counts include reads
  and writes of the online pin registry. Total requests also include payloads,
  shards and other objects.
- A unit is a published root, or one commit in the metadata case. Throughput
  includes cleanup. The grouped case has only 12 observations per interval.

## Comparison with direct WAL writes

Two sweeps of `cargo bench --locked --bench wal` on MinIO, in opposite interval
orders, measured 100 operations per case after five warm-ups. A single append
and a 64-record batch both used two HTTP requests per operation at every
interval. For 16 simultaneous appends sharing one writer, requests per group
were sensitive to when the next fragment could start.

| Interval | First sweep | Reverse sweep |
| --- | ---: | ---: |
| 500 µs | 4.00 | 4.00 |
| 5 ms | 4.00 | 4.00 |
| 20 ms | 4.00 | 2.36 |
| 100 ms | 2.12 | 2.00 |

A 100 ms interval made a single 1 KiB append take about 101 ms at the median
in both sweeps. Explicit batches kept request counts low without
imposing a longer interval on other writes.
