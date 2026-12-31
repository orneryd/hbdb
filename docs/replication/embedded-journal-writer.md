# Embedded replication journal writer

The first handoff moves replication journal FIFO collection, batch scheduling,
and shutdown drain into HBDB. NornicDB owns graph commands, admission, on-disk
WAL encoding, disk sync, and publication outcomes. Its adapter passes the
existing 1,000-entry queue, 100-entry batch threshold, and 10 ms flush interval
to the embedded writer.

The writer invokes one synchronous append callback at a time. The consumer
keeps completion and barrier policy in that callback. It seals producer
admission and joins in-flight sends before signaling the writer to drain. The
caller joins the writer before closing the journal.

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

## Recorded results

Eight alternating samples per build on Apple M2 Max, macOS arm64, Go 1.27.4.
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
