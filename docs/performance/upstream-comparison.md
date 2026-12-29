# HBDB vs. Badger v4.9.6

This comparison uses the latest published Badger release at the time of measurement, [v4.9.6](https://github.com/dgraph-io/badger/releases/tag/v4.9.6) at `fbd8d2e`, and [HBDB main at `7c5822b`](https://github.com/orneryd/hbdb/commit/7c5822bd6b90cb0b60acd21f5f04e6ee9d676098). Both engines ran on the same Linux amd64 machine with an AMD Ryzen 5 3600, Samsung SSD 860, ext4, Go 1.25.5, `GOMAXPROCS=4`, and `CGO_ENABLED=0`.

HBDB subsequently merged [authenticated XChaCha range reads](https://github.com/orneryd/hbdb/pull/25). A separate five-run comparison before and after that fix found overlapping latency ranges and the same allocation counts for the plaintext and legacy-AES selective-read workloads. The upstream comparison below remains pinned to its original revisions.

## Results

Each cell reports the median of five benchmark runs, followed by the lowest and highest run averages. The range shows variation across run averages. Request percentiles require individual timings. Allocated bytes count Go allocation per operation. Measuring peak memory or RSS requires process-level sampling.

| Workload | Badger time/op | HBDB time/op | Go allocated bytes/op, Badger → HBDB |
| --- | ---: | ---: | ---: |
| Warm 128-byte point read | 3.12 µs (2.97–3.31) | 2.52 µs (2.39–2.76) | 1,017 → 712 |
| Warm scan of 128 records | 53.93 µs (52.14–56.02) | 56.05 µs (54.77–58.32) | 536 → 536 |
| Synced 32-key transaction | 7.26 ms (7.00–7.91) | 6.89 ms (6.50–7.39) | 16,130 → 13,990 |
| 32-byte plaintext projection, whole-value checksum off | 2.26 µs (1.89–2.79) | 2.03 µs (1.68–2.03) | 640 → 311 |
| 32-byte legacy-AES projection, whole-value checksum off | 389.15 µs (341.11–474.63) | 2.84 µs (2.71–3.10) | 1,058,489 → 1,416 |
| 32-byte legacy-AES projection, whole-value checksum on | 528.31 µs (479.11–535.76) | 540.58 µs (468.82–565.11) | 1,058,489 → 1,058,165 |
| Prefix deletion, disjoint L0 | 106.53 ms (84.00–130.31) | 47.63 ms (33.37–56.22) | 110,231,113 → 87,255,912 |
| Prefix deletion, overlapping L0 | 83.67 ms (75.23–142.24) | 66.04 ms (65.14–77.79) | 110,234,040 → 88,604,808 |

Disjoint prefix deletion wrote **4,378,545 → 0 bytes of compaction SST output** per operation. The overlapping case wrote **4,378,547 bytes** with both engines. Plaintext and legacy-AES projection accounted for **1,048,606 → 58 logical value-log bytes** per operation. With whole-value checksum verification, both engines accounted for **1,048,606 bytes**.

The ordinary scan median was about **4% slower** on HBDB and the synced-write median about **5% lower**. Both timing ranges overlap. The 137× result describes the legacy-AES slice workload with whole-value checksum verification off on both engines. With verification on, the ranges overlap and HBDB verifies the full entry before returning the slice. HBDB used **15 → 10 Go allocations** per warm point read.

## What the workloads exercise

| Workload | Fixture and timed operation |
| --- | --- |
| Point read | One 128-byte value among 8,192 keys in a warm on-disk Snappy SST fixture. Both engines use `Txn.Get` and `Item.Value` inside an existing read transaction. |
| Ordered scan | Read the first 128 keys and 128-byte values in the same fixture with value prefetch disabled. A timed operation is one complete scan of those 128 records. |
| Synced write | Write the same 32 keys with 128-byte values in each transaction, with Snappy and `SyncWrites=true`. The benchmark measures commits in one store with one writer. |
| Projected read | Return the same 32 bytes at offset 12,345 from one of sixteen 1 MiB value-log records. Badger uses `Item.Value` and slices it in the callback. HBDB uses `Item.ValueRange`. We measured plaintext and legacy AES separately, with an additional AES run under whole-value checksum verification. |
| Prefix deletion | Delete a prefix from a lower-level table while Level 0 has roughly 4 MiB of uncompressed values. In one fixture, L0 is entirely outside the prefix. In the other, L0 also contains a matching key. Background compactors are disabled. The timer covers `DropPrefix`; after timing, the benchmark reopens the store and checks the deleted keys and a retained value. |

The projected-read value-log counters describe logical bytes accounted for by the engine. Physical reads and page faults require OS or device counters. The deletion figure counts SST output written during compaction. Total bytes written also include filesystem metadata, WAL writes, and device-level write amplification.

## Adoption trade-offs

- HBDB's ordinary point-read path uses the existing Badger APIs. The read benchmark holds a transaction open and uses a warmed SST. Applications that open a transaction per lookup, scan extensively, or wait on cold storage may see a different result.
- The prefix deletion shortcut applies only when Level 0 can be ruled out by its key bounds. The overlapping fixture still writes compaction output. A smaller SST rewrite in a fixture says little about SSD endurance without measuring the application's write mix.
- Use `Item.ValueRange` when the record layout gives you a known byte offset and you need a small part of a large value. Keep the read verification policy your application requires. Whole-value checksum verification checks the value-log entry before HBDB returns a slice. Write durability is governed separately by the application's sync policy. Both engines ran the synced-write fixture with `SyncWrites=true`.
- HBDB retains the upstream Go import path and runs as an embedded library. Applications select it with a pinned module replacement. Fork-only storage formats, including experimental columnar SSTs and XChaCha data files, require a compatible reader. See the [options and compatibility guide](../../NORNIC.md#compatibility-and-rollout) before enabling them.
- Shared SST caches can apply one configured budget across multiple open databases. Size the budget for your stores' combined hot data and measure hit rates and total process memory during rollout.

## Reproduce

From the HBDB root, run the same benchmark code against both pinned trees. The runner prints the resolved revisions, alternates engine order across five runs, and stores results, test binaries, and separate CPU profiles in the requested empty directory. The measured commands run sequentially. Fixed iteration counts are 1,000 synced commits and five prefix deletions per case. The read cases run for at least 250 ms per benchmark sample.

```sh
bash benchmarks/upstream/run.sh /tmp/hbdb-comparison
```

Use a quiet Linux host with local SSD storage for comparable results. The measured [samples](upstream-comparison.tsv) and [benchmark source](../../benchmarks/upstream/workloads_test.go) are included.
