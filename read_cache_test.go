package badger

import (
	"bytes"
	"fmt"
	"math/rand"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestSharedReadCacheAcrossStores(t *testing.T) {
	const blockCapacity, indexCapacity = 512 << 10, 128 << 10
	cache, err := NewReadCache(blockCapacity, indexCapacity)
	require.NoError(t, err)
	const keys = 320

	// Legacy opens generate the same file and block IDs in independent stores.
	// The new reader must isolate both the compressed blocks and encrypted indexes.
	var stores []*DB
	var opts []Options
	var data [][][]byte
	for _, kind := range []string{"plaintext", "aes", "xchacha"} {
		values := storeCacheFixture(keys, int64(len(stores)+1))
		option := appendStoreCacheFixture(t, kind, values)
		db, err := Open(option.WithSharedReadCache(cache))
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, db.Close()) })
		stores = append(stores, db)
		opts = append(opts, option)
		data = append(data, values)
	}
	for i, db := range stores {
		require.Same(t, stores[0].BlockCacheMetrics(), db.BlockCacheMetrics())
		require.Same(t, stores[0].IndexCacheMetrics(), db.IndexCacheMetrics())
		for value := range data[i] {
			require.NoError(t, assertCacheRead(db, value, data[i][value]))
		}
	}
	cache.blocks.Wait()
	cache.indexes.Wait()
	blocks, indexes := cache.blocks.Metrics, cache.indexes.Metrics
	require.Positive(t, blocks.CostAdded())
	require.Positive(t, indexes.CostAdded())
	require.LessOrEqual(t, blocks.CostAdded()-blocks.CostEvicted(), uint64(blockCapacity))
	require.LessOrEqual(t, indexes.CostAdded()-indexes.CostEvicted(), uint64(indexCapacity))
	_, err = stores[0].CacheMaxCost(BlockCache, blockCapacity*2)
	require.ErrorContains(t, err, "fixed")

	// DropAll can recycle SST filenames while peers still cache their contents.
	require.NoError(t, stores[0].DropAll())
	require.NoError(t, assertCacheRead(stores[1], 0, data[1][0]))
	require.NoError(t, stores[0].Close())
	require.Same(t, blocks, stores[1].BlockCacheMetrics())
	stopped, err := Open(opts[0].WithSharedReadCache(cache))
	require.NoError(t, err)
	defer stopped.Close()
	require.ErrorIs(t, assertCacheRead(stopped, 0, data[0][0]), ErrKeyNotFound)
	for i := range data[2] {
		require.NoError(t, assertCacheRead(stores[2], i, data[2][i]))
	}
	require.NoError(t, stopped.Close())
	require.NoError(t, stores[2].Close())
	require.NoError(t, stores[1].Close())
	require.Zero(t, cache.users)
	require.Nil(t, cache.blocks)
	require.Nil(t, cache.indexes)

	// The same files remain readable using the original standalone caches.
	for i := 1; i < len(opts); i++ {
		db, err := Open(opts[i])
		require.NoError(t, err)
		require.NoError(t, assertCacheRead(db, 0, data[i][0]))
		require.NoError(t, db.Close())
	}
}

func TestSharedReadCacheFailedOpenReleasesLease(t *testing.T) {
	cache, err := NewReadCache(512<<10, 128<<10)
	require.NoError(t, err)
	values := storeCacheFixture(2, 1)
	opts := appendStoreCacheFixture(t, "aes", values)
	_, err = Open(opts.WithSharedReadCache(cache).WithEncryptionKey(bytes.Repeat([]byte{3}, 32)))
	require.Error(t, err)
	require.Zero(t, cache.users)
	require.Nil(t, cache.blocks)
	db, err := Open(opts.WithSharedReadCache(cache))
	require.NoError(t, err)
	require.NoError(t, assertCacheRead(db, 0, values[0]))
	require.NoError(t, db.Close())
}

func TestSharedReadCacheRetiresColdAndWarmTables(t *testing.T) {
	values := storeCacheFixture(1024, 1)
	fixtureOptions := func(opts Options) Options {
		return opts.WithMemTableSize(512 << 10).WithNumCompactors(0).
			WithNumLevelZeroTables(24).WithNumLevelZeroTablesStall(32)
	}
	for _, warm := range []bool{false, true} {
		t.Run(fmt.Sprintf("warm_%t", warm), func(t *testing.T) {
			cache, err := NewReadCache(16<<20, 2<<20)
			require.NoError(t, err)
			retiringOpts := appendStoreCacheFixture(t, "xchacha", values, fixtureOptions)
			retiring, err := Open(retiringOpts.WithSharedReadCache(cache))
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, retiring.Close()) })
			require.Greater(t, len(retiring.Tables()), 1)

			peerValues := storeCacheFixture(16, 2)
			peerOpts := appendStoreCacheFixture(t, "xchacha", peerValues)
			peer, err := Open(peerOpts.WithSharedReadCache(cache))
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, peer.Close()) })
			for i := range peerValues {
				require.NoError(t, assertCacheRead(peer, i, peerValues[i]))
			}
			cache.blocks.Wait()
			retained := func() uint64 {
				m := cache.blocks.Metrics
				return m.CostAdded() - m.CostEvicted()
			}
			peerBytes := retained()
			if warm {
				for i := range values {
					require.NoError(t, assertCacheRead(retiring, i, values[i]))
				}
			}
			cache.blocks.Wait()
			before := retained()
			if warm {
				require.Greater(t, before, peerBytes)
			} else {
				require.Equal(t, peerBytes, before)
			}

			peerProgress := make(chan error, 1)
			go func() {
				for read := 0; read < 8; read++ {
					for i := range peerValues {
						if err := assertCacheRead(peer, i, peerValues[i]); err != nil {
							peerProgress <- err
							return
						}
					}
				}
				peerProgress <- nil
			}()
			start := time.Now()
			require.NoError(t, retiring.Close())
			took := time.Since(start)
			require.NoError(t, <-peerProgress)
			cache.blocks.Wait()
			require.Equal(t, peerBytes, retained())
			t.Logf("closing took %v, aggregate block bytes %d -> %d", took, before, retained())
		})
	}
}

func BenchmarkSSTReadCache(b *testing.B) {
	for _, kind := range []string{"plaintext", "xchacha"} {
		values := storeCacheFixture(64, 1)
		opts := appendStoreCacheFixture(b, kind, values)
		for _, shared := range []bool{false, true} {
			b.Run(fmt.Sprintf("%s/shared_%t", kind, shared), func(b *testing.B) {
				if shared {
					cache, err := NewReadCache(opts.BlockCacheSize, opts.IndexCacheSize)
					require.NoError(b, err)
					opts = opts.WithSharedReadCache(cache)
				}
				db, err := Open(opts)
				require.NoError(b, err)
				defer db.Close()
				for i, value := range values {
					require.NoError(b, assertCacheRead(db, i, value))
				}
				db.blockCache.Wait()
				hits := db.BlockCacheMetrics().Hits()
				b.ReportAllocs()
				b.ResetTimer()
				for i := range b.N {
					idx := i % len(values)
					if err := assertCacheRead(db, idx, values[idx]); err != nil {
						b.Fatal(err)
					}
				}
				b.StopTimer()
				b.ReportMetric(float64(db.BlockCacheMetrics().Hits()-hits)/float64(b.N), "cache-hits/op")
			})
		}
	}
}

func storeCacheFixture(keys int, seed int64) [][]byte {
	random := rand.New(rand.NewSource(seed))
	values := make([][]byte, keys)
	for i := range values {
		values[i] = make([]byte, 2048)
		_, _ = random.Read(values[i])
	}
	return values
}

func appendStoreCacheFixture(tb testing.TB, kind string, values [][]byte, configure ...func(Options) Options) Options {
	tb.Helper()
	options := DefaultOptions(tb.TempDir()).WithLogger(nil).
		WithMemTableSize(2 << 20).WithBaseTableSize(2 << 20).
		WithValueThreshold(16 << 10).WithValueLogFileSize(8 << 20).
		WithBlockCacheSize(1 << 20).WithIndexCacheSize(128 << 10)
	for _, modify := range configure {
		options = modify(options)
	}
	if kind != "plaintext" {
		options = options.WithEncryptionKey(bytes.Repeat([]byte{1}, 32))
	}
	if kind == "xchacha" {
		options = options.WithEncryptionAlgorithm(EncryptionXChaCha20Poly1305)
	}
	db, err := Open(options)
	require.NoError(tb, err)
	defer db.Close()
	wb := db.NewWriteBatch()
	defer wb.Cancel()
	for i, value := range values {
		require.NoError(tb, wb.Set([]byte(strconv.Itoa(i)), value))
	}
	require.NoError(tb, wb.Flush())
	require.NoError(tb, db.Close())
	return options
}

func assertCacheRead(db *DB, i int, value []byte) error {
	return db.View(func(txn *Txn) error {
		item, err := txn.Get([]byte(strconv.Itoa(i)))
		if err != nil {
			return err
		}
		return item.Value(func(observed []byte) error {
			if !bytes.Equal(observed, value) {
				return fmt.Errorf("cached value for key %d differs", i)
			}
			return nil
		})
	})
}
