// SPDX-FileCopyrightText: © 2026 HBDB contributors
// SPDX-License-Identifier: Apache-2.0

package upstream_test

import (
	"bytes"
	"expvar"
	"fmt"
	"os"
	"strconv"
	"testing"

	badger "github.com/dgraph-io/badger/v4"
	"github.com/dgraph-io/badger/v4/options"
)

func check(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func open(t testing.TB, opts badger.Options) *badger.DB {
	t.Helper()
	db, err := badger.Open(opts)
	check(t, err)
	return db
}

func seed(t testing.TB, opts badger.Options, keys [][]byte, value []byte) {
	t.Helper()
	db := open(t, opts)
	for _, key := range keys {
		check(t, db.Update(func(txn *badger.Txn) error { return txn.Set(key, value) }))
	}
	check(t, db.Close())
}

func keysFor(prefix string, count int) [][]byte {
	keys := make([][]byte, count)
	for i := range keys {
		keys[i] = fmt.Appendf(nil, "%s%05d", prefix, i)
	}
	return keys
}

func expectValue(want []byte) func([]byte) error {
	return func(got []byte) error {
		if !bytes.Equal(got, want) {
			return fmt.Errorf("wrong value: got %d bytes, want %d", len(got), len(want))
		}
		return nil
	}
}

func BenchmarkAdoptionRead(b *testing.B) {
	keys := keysFor("records/", 8192)
	value := bytes.Repeat([]byte{0x53}, 128)
	opts := badger.DefaultOptions(b.TempDir()).WithLogger(nil).WithNumCompactors(0).
		WithCompactL0OnClose(false).WithCompression(options.Snappy).WithMetricsEnabled(false)
	seed(b, opts, keys, value)
	db := open(b, opts)
	b.Cleanup(func() { check(b, db.Close()) })
	validate := expectValue(value)

	b.Run("Point128", func(b *testing.B) {
		txn := db.NewTransaction(false)
		defer txn.Discard()
		i := 0
		b.ReportAllocs()
		for b.Loop() {
			item, err := txn.Get(keys[i])
			check(b, err)
			check(b, item.Value(validate))
			i = (i + 1693) % len(keys)
		}
	})

	b.Run("Scan128x128", func(b *testing.B) {
		txn := db.NewTransaction(false)
		defer txn.Discard()
		opts := badger.DefaultIteratorOptions
		opts.PrefetchValues = false
		iter := txn.NewIterator(opts)
		defer iter.Close()
		b.ReportAllocs()
		for b.Loop() {
			iter.Rewind()
			for i := 0; i < 128; i++ {
				if !iter.Valid() || !bytes.Equal(iter.Item().Key(), keys[i]) {
					b.Fatalf("wrong scan key at %d", i)
				}
				check(b, iter.Item().Value(validate))
				iter.Next()
			}
		}
	})
}

func BenchmarkAdoptionSyncWrite(b *testing.B) {
	db := open(b, badger.DefaultOptions(b.TempDir()).WithLogger(nil).
		WithSyncWrites(true).WithCompression(options.Snappy).WithMetricsEnabled(false))
	b.Cleanup(func() { check(b, db.Close()) })
	value := bytes.Repeat([]byte{0x53}, 128)
	keys := keysFor("write/", 32)
	b.ReportAllocs()
	for b.Loop() {
		check(b, db.Update(func(txn *badger.Txn) error {
			for _, key := range keys {
				if err := txn.Set(key, value); err != nil {
					return err
				}
			}
			return nil
		}))
	}
	check(b, db.View(func(txn *badger.Txn) error {
		item, err := txn.Get(keys[len(keys)-1])
		if err != nil {
			return err
		}
		return item.Value(expectValue(value))
	}))
}

type valueRanger interface {
	ValueRange(start, length uint32, fn func([]byte) error) error
}

func BenchmarkAdoptionRange(b *testing.B) {
	const start, length = 12345, 32
	for _, mode := range []struct {
		name     string
		aes      bool
		checksum bool
	}{{name: "Plain"}, {name: "AES", aes: true}, {name: "AESWholeChecksum", aes: true, checksum: true}} {
		b.Run(mode.name, func(b *testing.B) {
			value := make([]byte, 1<<20)
			for i := range value {
				value[i] = byte(i*131 + i/257)
			}
			keys := keysFor("large/", 16)
			opts := badger.DefaultOptions(b.TempDir()).WithLogger(nil).WithNumCompactors(0).
				WithCompactL0OnClose(false).WithValueThreshold(1024).WithCompression(options.None).
				WithMetricsEnabled(true).WithVerifyValueChecksum(mode.checksum)
			if mode.aes {
				opts = opts.WithEncryptionKey(bytes.Repeat([]byte{0x53}, 32)).WithIndexCacheSize(8 << 20)
			}
			seed(b, opts, keys, value)
			db := open(b, opts)
			b.Cleanup(func() { check(b, db.Close()) })
			txn := db.NewTransaction(false)
			defer txn.Discard()
			validate := expectValue(value[start : start+length])
			slice := func(whole []byte) error { return validate(whole[start : start+length]) }
			var read func(*badger.Item) error
			if _, ok := any((*badger.Item)(nil)).(valueRanger); ok {
				read = func(item *badger.Item) error {
					return any(item).(valueRanger).ValueRange(start, length, validate)
				}
			} else {
				read = func(item *badger.Item) error { return item.Value(slice) }
			}
			metric := expvar.Get("badger_read_bytes_vlog").(*expvar.Int)
			before := metric.Value()
			i := 0
			b.ReportAllocs()
			for b.Loop() {
				item, err := txn.Get(keys[i])
				check(b, err)
				check(b, read(item))
				i = (i + 1) % len(keys)
			}
			b.ReportMetric(float64(metric.Value()-before)/float64(b.N), "vlog-B/op")
		})
	}
}

func compactionBytes(t testing.TB) int64 {
	t.Helper()
	var total int64
	expvar.Get("badger_write_bytes_compaction").(*expvar.Map).Do(func(kv expvar.KeyValue) {
		n, err := strconv.ParseInt(kv.Value.String(), 10, 64)
		check(t, err)
		total += n
	})
	return total
}

func BenchmarkAdoptionDropPrefix(b *testing.B) {
	for _, overlap := range []bool{false, true} {
		name := "DisjointL0"
		if overlap {
			name = "OverlappingL0"
		}
		b.Run(name, func(b *testing.B) {
			root := b.TempDir()
			retained := keysFor("retain/", 2048)
			value := bytes.Repeat([]byte{0x53}, 2048)
			removed := []byte("drop/key")
			removedL0 := []byte("drop/l0")
			var written int64
			b.ReportAllocs()
			for b.Loop() {
				b.StopTimer()
				dir, err := os.MkdirTemp(root, "store-")
				check(b, err)
				opts := badger.DefaultOptions(dir).WithLogger(nil).WithNumCompactors(0).
					WithCompression(options.None).WithCompactL0OnClose(false).WithMetricsEnabled(true)
				seed(b, opts.WithCompactL0OnClose(true), [][]byte{removed}, value)
				l0Keys := retained
				if overlap {
					l0Keys = append([][]byte{removedL0}, retained...)
				}
				seed(b, opts, l0Keys, value)
				db := open(b, opts)
				before := compactionBytes(b)
				b.StartTimer()
				err = db.DropPrefix([]byte("drop/"))
				b.StopTimer()
				check(b, err)
				written += compactionBytes(b) - before
				check(b, db.Close())

				db = open(b, opts)
				check(b, db.View(func(txn *badger.Txn) error {
					for _, key := range [][]byte{removed, removedL0} {
						if _, err := txn.Get(key); err != badger.ErrKeyNotFound {
							return fmt.Errorf("deleted key %q: got %v", key, err)
						}
					}
					item, err := txn.Get(retained[len(retained)-1])
					if err != nil {
						return err
					}
					return item.Value(expectValue(value))
				}))
				check(b, db.Close())
				check(b, os.RemoveAll(dir))
				b.StartTimer()
			}
			b.ReportMetric(float64(written)/float64(b.N), "compacted-B/op")
		})
	}
}
