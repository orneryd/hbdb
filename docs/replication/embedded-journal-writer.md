# Embedded replication journal writer

HBDB owns the replication journal’s bounded FIFO, batch threshold, timer,
flush barriers, and admission seal. NornicDB owns graph commands, on-disk
WAL encoding, the physical sync operation, and publication outcomes. The
adapter still uses the 1,000-entry queue, 100-entry batch threshold, and 10 ms
flush interval.

```mermaid
flowchart TB
    Apply["NornicDB ApplyCommand"] --> Enqueue["HBDB journal FIFO"]
    Flush["NornicDB FlushWAL"] --> Enqueue
    Enqueue --> Batch["HBDB batch scheduler"]
    Batch --> Append["NornicDB WAL append and projection"]
    Append --> Barrier["HBDB releases flush barrier"]
    Barrier --> Sync["NornicDB physically syncs WAL"]
    Close["Close seals admission"] --> Drain["HBDB drains accepted entries"]
    Drain --> File["NornicDB closes WAL after writer exits"]
```

Flush holds its admission until the batch containing the barrier completes
and its physical sync callback returns. A retained append failure prevents
sync and is returned through the existing error path. A physical sync
failure keeps its separate return path. Shutdown waits for these admitted
flushes and then drains queued writes. Graph-native work and listeners run
outside this gate, so a listener can close the owner without deadlocking.

The [integration patch](nornicdb-journal-writer.patch) targets NornicDB commit
`04a8e161b6025023bb4eabc26b27b90932eaa7c3`. Both verification binaries keep the
same Badger pin. The candidate delegates journal scheduling to HBDB. This
patch is a review fixture for the NornicDB integration.

## Reproduce

Run from the HBDB checkout with Go 1.27.4, Python 3, and a NornicDB checkout
containing the pinned commit. The scratch worktrees isolate both builds.

```sh
hbdb=$(pwd)
nornic=/absolute/path/to/NornicDB
scratch=$(mktemp -d)
ref=04a8e161b6025023bb4eabc26b27b90932eaa7c3
fixture="$hbdb/docs/replication/handoff_durability_test.go.txt"

git -C "$nornic" worktree add --detach "$scratch/baseline" "$ref"
git -C "$nornic" worktree add --detach "$scratch/candidate" "$ref"
git -C "$scratch/candidate" apply --unidiff-zero "$hbdb/docs/replication/nornicdb-journal-writer.patch"
for side in baseline candidate; do
  cp "$fixture" "$scratch/$side/pkg/replication/handoff_durability_test.go"
done

(cd "$scratch/baseline" && go test -c -o "$scratch/baseline.test" ./pkg/replication)
(cd "$scratch/candidate" &&
  cp go.mod handoff.mod && cp go.sum handoff.sum &&
  go mod edit -modfile=handoff.mod -require=github.com/orneryd/hbdb@v0.0.0 -replace="github.com/orneryd/hbdb=$hbdb" &&
  go test -modfile=handoff.mod -c -o "$scratch/candidate.test" ./pkg/replication)

python3 "$hbdb/docs/replication/check-reopen.py" "$scratch/baseline.test" "$scratch/candidate.test"
"$scratch/candidate.test" -test.run='Test(StorageAdapter|RetiredReplication|HAQuorum|HAAsync|Projection)'
```

The fixture writes 137 records through the public replication adapter, mixes
queued and published acknowledgments, explicitly syncs the WAL, then kills
the writer. Every baseline/candidate writer-reader pairing must recover and
replay all records at the same ordered positions, with and without WAL
encryption. The fixture exercises abrupt process death after the sync boundary.
Power loss, mixed-version peers, and protocol migration require separate evidence.

For performance, alternate the binaries on a quiet host using the same Go
version, parallelism, settings, and local disk. Capture CPU profiles separately.

```sh
for round in 1 2 3 4 5 6 7 8; do
  if [ $((round % 2)) -eq 1 ]; then set -- baseline candidate
  else set -- candidate baseline
  fi
  for side do
    "$scratch/$side.test" -test.run='^$' -test.bench='^Benchmark(StorageAdapter_ApplyCommand_CreateNode|EmbeddedJournalPublished)$' -test.benchmem -test.benchtime=600ms
  done
done
```

The queued benchmark exercises application and journal admission. The
published benchmark waits for the command's own journal position. Both use
a real replication WAL and a memory graph engine. They isolate journal
scheduling from changes to the graph storage engine.

## Initial handoff results

These samples are from the initial batching-only handoff, before the FIFO admission and barriers moved. Eight alternating samples per build ran on Apple M2 Max, macOS arm64, Go 1.27.4.
All eight crash/reopen combinations recovered and replayed all 137 records.

| Replication adapter workload | Baseline median | HBDB writer median | Baseline allocations/op | HBDB allocations/op |
| --- | ---: | ---: | ---: | ---: |
| Queued create | 22.35 µs/op | 21.90 µs/op | 207 | 207 |
| Published create | 10.021 ms/op | 10.019 ms/op | 212 | 211 |

The queued ranges overlapped (20.97–23.04 µs/op baseline, 21.56–23.35 µs/op
candidate). Published creates retained the same roughly 10 ms cadence.
The measurements showed no regression on these fixtures. Both CPU profiles
were dominated by runtime wake/wait and file syscalls.
[Raw benchmark samples](journal-writer-benchmarks.tsv).

## Full-server failover probe

After building the baseline and candidate consumer worktrees above, build
the real NornicDB server for each worktree. The build tags disable the
embedded UI bundle and local inference for this headless test. The fixture
uses the server’s public Cypher transaction endpoint, separate on-disk
stores, real peer transports, and SIGKILL during write traffic.

```sh
(cd "$scratch/baseline" &&
  go build -tags noui,nolocalllm -o "$scratch/nornic-baseline" ./cmd/nornicdb)
(cd "$scratch/candidate" &&
  go build -tags noui,nolocalllm -modfile=handoff.mod \
    -o "$scratch/nornic-candidate" ./cmd/nornicdb)

python3 "$hbdb/docs/replication/check-server-failover.py" \
  "$scratch/nornic-baseline" "$scratch/servers-baseline"
python3 "$hbdb/docs/replication/check-server-failover.py" \
  "$scratch/nornic-candidate" "$scratch/servers-candidate"
```

The fixture writes a prefix and waits for convergence before killing the
leader under load. It verifies client-acknowledged IDs on the replacement
leader, writes against that leader, restarts the old node on its original
directory, and verifies catch-up. For HA async, the required prefix excludes
acknowledgments for writes that the standby may not yet have received. For
HA quorum, the standby must retain the in-flight acknowledged prefix.
A blocked mode yields a nonzero exit. Run the commands independently when
collecting both histories.

| Mode | Baseline and candidate observations |
| --- | --- |
| Standalone | Both restarted with every acknowledged record. The candidate retained 13 writes acknowledged during the kill window. |
| HA async | Both preserved the confirmed standby prefix. Promotion was refused because the primary data and schema had no verified cut. Rejoin after promotion was blocked. |
| HA quorum | Both standbys retained all acknowledged records from the kill window. The candidate retained all five. Both refused promotion under the same verification guard. Rejoin after promotion was blocked. |
| Raft | Four runs per build passed acknowledged-write checks after a new-term write and old-node rejoin. Both builds also reproduced a transient case where the replacement leader had one fewer visible record before accepting a write in its term. The record appeared after that write. |
| Multi-region | Neither build elected a local leader in the three-voter region. The real transport rejected incoming vote requests because the outer multi-region runtime did not register the Raft handler. Primary loss and catch-up could not be exercised. |

The HA guard and missing multi-region handler reproduce without the HBDB
worker. The worker does not bypass either safety or lifecycle behavior.
[Recorded probe outcomes](server-failover-results.jsonl).

## FIFO admission and flush handoff evidence

The updated consumer removes the NornicDB queue lock and its special barrier
request. It calls HBDB `JournalWriter.Enqueue`, `Flush`, and `CloseAdmission`
from the original paths. Its native WAL append and sync implementations
remain the same. The real-server matrix on this revision again recovered
every standalone acknowledgment and passed Raft leader replacement and
rejoin. HA standby retained the required prefixes, including all four
quorum acknowledgments from the crash window. The same HA promotion and
multi-region election blockers remain. The journal format also passed all
eight plaintext and encrypted post-sync process-kill pairings in both
directions against the previous draft.

### Compare performance against the previous draft

Use HBDB revision `a254805fab9e951fb50bf0c731d03f71a0630d4e` and its matching
NornicDB integration patch for the previous binary. Use the current revision
and its matching patch for the candidate. Both consumer worktrees start at
NornicDB `04a8e161b6025023bb4eabc26b27b90932eaa7c3`. In both worktrees copy
[journal_flush_bench_test.go.txt](journal_flush_bench_test.go.txt) into
`pkg/replication/journal_flush_bench_test.go` before compiling the test binaries.
One flush iteration submits eight writes through `ApplyCommand` and waits for the adapter’s explicit `FlushWAL`.

| Workload | Previous median | Candidate median | Sampling |
| --- | ---: | ---: | --- |
| Explicit flush (eight writes and a sync) | 23.55 ms | 23.91 ms | `GOMAXPROCS=4`, 350 ms runs |
| Published create | 10.38 ms | 10.23 ms | `GOMAXPROCS=4`, 350 ms runs |
| Queued create | 182.69 µs | 280.44 µs | `GOMAXPROCS=4`, 350 ms runs |
| Queued create recheck | 200.98 µs | 202.05 µs | `GOMAXPROCS=12`, fixed 8,000 writes |

Each row represents eight alternating samples per build on the same Apple
M2 Max. Other workloads were active on the host. The queued results disagreed
between sampling protocols, and the fixed-iteration recheck had a wide
candidate range (146–561 µs). Both queued benchmarks reported the same
median allocation count between builds. Separate CPU profiles were dominated
by runtime thread wakeups and system calls. This evidence leaves queued-write
performance parity unqualified. [Raw paired samples](journal-admission-benchmarks.tsv).
