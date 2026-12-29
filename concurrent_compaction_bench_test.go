/*
 * SPDX-FileCopyrightText: © 2017-2026 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

package badger

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"math/rand"
	"os"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// BenchmarkConcurrentCompaction uses Badger's managed API, which NornicDB uses
// for its persistent stores. Most operations are point reads. Every eighth
// operation updates eight keys in a worker's own shard, so the benchmark
// exercises the storage queues without deliberate transaction conflicts.
// BADGER_BENCH_OPS_PER_SEC optionally paces the shared operation schedule.
func BenchmarkConcurrentCompaction(b *testing.B) {
	var rate int64
	if raw := os.Getenv("BADGER_BENCH_OPS_PER_SEC"); raw != "" {
		value, err := strconv.ParseInt(raw, 10, 64)
		require.NoError(b, err)
		require.Positive(b, value)
		rate = value
	}
	for _, workers := range []int{1, 4, 16, 32, 64} {
		b.Run(fmt.Sprintf("Workers%d", workers), func(b *testing.B) {
			type latency struct{ read, write []time.Duration }
			const keys, batchSize = 32768, 8
			var compactions atomic.Int64
			opt := DefaultOptions(b.TempDir()).WithLogger(nil).
				WithEncryptionKey(bytes.Repeat([]byte{0xa5}, 32)).
				WithBlockCacheSize(16 << 20).WithIndexCacheSize(2 << 20).
				WithValueThreshold(64 << 10).WithMemTableSize(4 << 20).
				WithBaseTableSize(2 << 20).WithValueLogFileSize(64 << 20).
				WithMetricsEnabled(false).WithNumCompactors(4).
				WithCompactionObserver(func(_ int, _ time.Duration, err error) {
					if err == nil {
						compactions.Add(1)
					}
				})
			db, err := OpenManaged(opt)
			require.NoError(b, err)
			defer func() { require.NoError(b, db.Close()) }()
			rng := rand.New(rand.NewSource(19))
			values := make([][]byte, 128)
			for i := range values {
				length := 384
				if i%4 == 0 {
					length = 8192
				}
				values[i] = make([]byte, length)
				_, _ = rng.Read(values[i])
			}
			key := func(id int) []byte {
				buf := []byte("tenant:node:\x00\x00\x00\x00")
				binary.BigEndian.PutUint32(buf[len(buf)-4:], uint32(id))
				return buf
			}
			for start := 0; start < keys; start += 128 {
				tx := db.NewTransactionAt(0, true)
				for i := start; i < start+128; i++ {
					require.NoError(b, tx.Set(key(i), values[i%len(values)]))
				}
				require.NoError(b, tx.CommitAt(1, nil))
			}
			// Keep the seed snapshot available while writers add versions.
			db.SetDiscardTs(1)
			var seq atomic.Uint64
			seq.Store(1)
			before := compactions.Load()
			latencies := make([]latency, workers)
			var wg sync.WaitGroup
			errs := make(chan error, workers)
			b.ReportAllocs()
			b.ResetTimer()
			begin := time.Now()
			for g := range workers {
				wg.Add(1)
				go func() {
					defer wg.Done()
					rd := rand.New(rand.NewSource(int64(g) + 123))
					for i := g; i < b.N; i += workers {
						if rate != 0 {
							scheduled := begin.Add(time.Duration(int64(i) * int64(time.Second) / rate))
							if delay := time.Until(scheduled); delay > 0 {
								time.Sleep(delay)
							}
						}
						takeSample := (i/workers)%64 < 8
						var started time.Time
						if takeSample {
							started = time.Now()
						}
						write := ((i/workers)+g)%8 == 0
						if write {
							tx := db.NewTransactionAt(math.MaxUint64, true)
							for j := 0; j < batchSize; j++ {
								id := rd.Intn(keys/workers)*workers + g
								if err := tx.Set(key(id), values[rd.Intn(len(values))]); err != nil {
									tx.Discard()
									errs <- err
									return
								}
							}
							version := seq.Add(1)
							if err := tx.CommitAt(version, nil); err != nil {
								errs <- err
								return
							}
						} else {
							id := rd.Intn(keys)
							readTs := uint64(math.MaxUint64)
							checkSnapshot := (i/workers)%127 == 0
							if checkSnapshot {
								readTs = 1
							}
							tx := db.NewTransactionAt(readTs, false)
							item, err := tx.Get(key(id))
							if err == nil {
								err = item.Value(func(v []byte) error {
									if checkSnapshot && !bytes.Equal(v, values[id%len(values)]) {
										return fmt.Errorf("snapshot changed for key %d", id)
									}
									if len(v) != 384 && len(v) != 8192 {
										return fmt.Errorf("unexpected value length %d", len(v))
									}
									return nil
								})
							}
							tx.Discard()
							if err != nil {
								errs <- err
								return
							}
						}
						if takeSample {
							elapsed := time.Since(started)
							if write {
								latencies[g].write = append(latencies[g].write, elapsed)
							} else {
								latencies[g].read = append(latencies[g].read, elapsed)
							}
						}
					}
				}()
			}
			wg.Wait()
			b.StopTimer()
			close(errs)
			for err := range errs {
				require.NoError(b, err)
			}
			var allRead, allWrite []time.Duration
			for _, r := range latencies {
				allRead = append(allRead, r.read...)
				allWrite = append(allWrite, r.write...)
			}
			p95 := func(samples []time.Duration) float64 {
				if len(samples) == 0 {
					return 0
				}
				slices.Sort(samples)
				return float64(samples[(len(samples)-1)*95/100].Nanoseconds()) / 1e3
			}
			b.ReportMetric(p95(allRead), "read-p95-us")
			b.ReportMetric(p95(allWrite), "write-p95-us")
			b.ReportMetric(float64(compactions.Load()-before), "compactions")
		})
	}
}
