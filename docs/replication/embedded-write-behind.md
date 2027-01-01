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

### Benchmark commands

Use the same builds, a quiet host, the same CPU affinity within each pair, and
local disk for both fixtures. Alternate which build runs first. Use the read
and write selectors in separate invocations so the nested write selector
does not filter out the leaf read benchmarks.

```sh
export GOMAXPROCS=4
./storage.test -test.run='^$' -test.bench='^BenchmarkHBDBWriteBehindReadWrite$' \
  -test.benchtime=12000x -test.benchmem
./storage.test -test.run='^$' \
  -test.bench='^BenchmarkNOR136WriteBehindCost$/^nodes=1$/^(buffered-ack|buffered-ack-drain)$' \
  -test.benchtime=12000x -test.benchmem
```

The pending-read fixture reads the same acknowledged overlay entry. The
mixed fixture performs seven reads per update and flushes every 64 updates.
The write fixture distinguishes acknowledgement from acknowledgement plus
an explicit drain. The fixtures use the same WAL settings on both sides.

### Recorded results

All four baseline and candidate reader/writer combinations passed five
Linux attempts each. The storage test also passed locally alongside the
existing flush-admission, cancellation, retry, and notification regressions.
[Process-kill samples](write-behind-crash-recovery.txt).

The matched benchmark ran on Radeon with Go 1.27.4, Linux amd64, a Ryzen 5
3600, and an ext4 volume on a Samsung SSD 860. Each workload has ten paired
samples of 12,000 operations per build. Each pair used the same two physical
cores and SMT siblings, and the order alternated. Before every pair, the
selected CPUs and SSD had at least 85% measured idle time over five seconds.
The busiest accepted CPU and SSD were 14.31% and 14.48% busy. The initial
90%-idle preflight found no eligible window.

| Workload | Previous median | Candidate median | Previous range | Candidate range | Allocations/op, both |
| --- | ---: | ---: | ---: | ---: | ---: |
| Read a pending node | 1.17 µs | 1.01 µs | 0.64–1.50 µs | 0.63–1.18 µs | 5 |
| Seven reads per write | 16.59 µs | 15.67 µs | 13.40–36.76 µs | 12.35–22.93 µs | 26 |
| Buffered write acknowledgement | 111.81 µs | 108.20 µs | 102.04–129.15 µs | 100.64–114.44 µs | 141 |
| Buffered write acknowledgement and drain | 165.56 µs | 164.35 µs | 157.64–181.71 µs | 156.60–175.60 µs | 317 |

All timing ranges overlapped. No regression was observed in these fixtures.
The CPU profiles were collected after timing. See the
[raw samples](write-behind-benchmarks.tsv) and
[ambient load measurements](write-behind-host-load.jsonl).

## Real NornicDB server failover

The [NornicDB integration candidate](https://github.com/orneryd/NornicDB/commit/431287b743f98adea5081f9e4b13d1bb993f7b43)
ports the handoff to the active `release/v1.5.7` code and pins HBDB
`3947c85b9129cec2cb349ae5722d877d365e1d93`. The comparison baseline is
NornicDB `d9d23b62ad7d7c820bfa9d6f31dbd47d01363283` with HBDB v1.0.0.

The [server probe](check-server-failover.py) launches Linux processes on
loopback using their normal HTTP transaction endpoint. It enables
`NORNICDB_ASYNC_WRITES_ENABLED`, checks the write-behind startup line on each
server, and sends each write identifier once. It kills the primary or leader
after a client acknowledgement while clients are still writing. The rejoin
check reads the original data directory after restart and verifies the
pre-crash acknowledgements and five writes from the replacement leader.

| NornicDB mode | Baseline | Integration candidate |
| --- | --- | --- |
| Standalone | Recovered 188 acknowledgements after restart | Recovered 175 acknowledgements after restart |
| HA async | Four of 75 acknowledgements were absent from the standby immediately after the crash. Promotion refused. | Six of 137 acknowledgements were absent from the standby immediately after the crash. Promotion refused. |
| HA quorum | All eight acknowledgements were on the standby. Promotion refused. | All six acknowledgements were on the standby. Promotion refused. |
| Raft | Three of three single-attempt runs kept all acknowledgements and verified rejoin and catch-up | Three of three single-attempt runs kept all acknowledgements and verified rejoin and catch-up |
| Multi-region | Local Raft vote RPC had no registered handler. No leader elected. | Same election failure |

The first probe used retryable seed writes and reported duplicate probe IDs
on one candidate Raft follower before failover. The duplicate did not recur
in the three candidate runs with single-attempt writes. Its cause remains
unconfirmed. The [raw results](write-behind-server-failover.jsonl) retain the
initial probe and all six single-attempt Raft outcomes.

HA's storage adapter has no verified data-and-schema cut for promotion.
Async HA acknowledges before the replica catches up. Both conditions are
present in the unmodified baseline. Multi-region startup registers its
wrapper as the handler owner, while vote handlers live on the embedded local
Raft replicator. The standalone and Raft checks passed. The merge gate
remains blocked by HA and multi-region.
