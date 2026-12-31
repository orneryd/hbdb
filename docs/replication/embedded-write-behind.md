# Embedded graph write-behind

HBDB coordinates the active generation, sealed FIFO, timer and size-triggered
rotation, drain retries and flush barriers. NornicDB still prepares graph
transactions, appends recovery records under its existing WAL policy, and
publishes the graph overlay and MVCC state at acknowledgement. NornicDB also
owns indexes, counts, notifications, and generation memory leases.

This is a second queue alongside the
[replication journal FIFO](embedded-journal-writer.md). The journal queue
orders replication records. The write-behind queue orders already-accepted
graph commits for application to the KV store.

```mermaid
flowchart TB
    Commit["NornicDB validates and journals a graph commit"]
    Visible["NornicDB updates the read overlay and publishes the MVCC cut"]
    Active["HBDB tracks the active generation under the same lock"]
    Ack["NornicDB acknowledges the graph write"]
    Read["NornicDB reads pending state through the graph overlay"]
    Seal["HBDB seals the generation at the existing timer, size or flush boundary"]
    Drain["HBDB claims the oldest sealed generation"]
    Apply["NornicDB applies it to KV and updates derived state"]
    Retire["HBDB retires the FIFO head as NornicDB updates its overlay"]
    Notify["NornicDB delivers and settles notifications"]
    Commit --> Active --> Visible --> Ack --> Read
    Active --> Seal --> Drain --> Apply --> Retire --> Notify
    Flush["NornicDB requests a flush"] --> Seal
```

The integration uses the same visibility lock for publication, rotation and
retirement. Fresh reads can still find acknowledged graph writes while they
are waiting to drain. A cancellable flush can stop waiting without canceling
accepted replay. NornicDB keeps its existing settlement and notification
boundaries after the queue drains. Timer defaults, adaptive sizing, config
flags, journal records, and on-disk format require no migration.

## Queue API

| HBDB API | NornicDB integration |
| --- | --- |
| `Queue.ActiveLocked`, `AddOpsLocked` | Append accepted graph state and track its size while holding the visibility lock. |
| `Queue.Rotate`, `SignalDrain` | Capture the generations covered by a flush and wake the existing replay worker. |
| `Queue.Flush` | Drain the queue or wait for the selected frontier. A request can cancel its wait while accepted writes continue replaying. |
| `Queue.RetireFrontLocked` | Remove the FIFO head atomically with updates to the overlay and pending indexes. |
| `Queue.Close` | Join the background worker. The NornicDB engine orders its own final flush and listener settlement. |

## Verification

Apply the [replication journal patch](nornicdb-journal-writer.patch) to both
NornicDB checkouts at `04a8e161b6025023bb4eabc26b27b90932eaa7c3`.
Apply the [write-behind patch](nornicdb-write-behind.patch) to the candidate
only. Both patches use `git apply --unidiff-zero`. The baseline HBDB revision
is `159080b750a473fc830f615218e1176a768ca56b`. Build
`./pkg/storage` against the matching HBDB checkout as described in the
[embedded journal guide](embedded-journal-writer.md#reproduce).
Copy `pkg/storage/hbdb_writebehind_test.go` from the patched checkout into
the baseline before compiling both storage test binaries.

Run the child and parent with any pairing of the test binaries.

```sh
NORNIC_HBDB_WRITEBEHIND_CHILD_BIN=/absolute/path/to/writer.test \
  ./reader.test -test.run='^TestHBDBWriteBehindCrash$' -test.v -test.count=5
```

The child acknowledges three successive versions through the actual buffered
transaction path. It reads each acknowledged version through the graph
overlay and checks that the physical node is still absent before the parent
kills it. The reopened engine must recover all three writes, show the last
acknowledged version, count the node once, and skip the same records on a
second replay. The fixture uses the normal buffered acknowledgement with no
extra WAL sync. It tests process death on the existing disk format.
