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
