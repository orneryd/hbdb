/*
 * SPDX-FileCopyrightText: © 2017-2026 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

package badger

import (
	"bytes"
	"expvar"
	"fmt"
	"os"
	"strconv"
	"testing"

	"github.com/dgraph-io/badger/v4/options"
	"github.com/dgraph-io/badger/v4/y"
	"github.com/stretchr/testify/require"
)

func TestDropPrefixDoesNotRewriteDisjointL0(t *testing.T) {
	for _, algorithm := range []EncryptionAlgorithm{EncryptionAES, EncryptionXChaCha20Poly1305} {
		t.Run(fmt.Sprint(algorithm), func(t *testing.T) {
			opts := DefaultOptions(t.TempDir()).WithLogger(nil).WithNumCompactors(0).
				WithIndexCacheSize(8 << 20).
				WithEncryptionKey(bytes.Repeat([]byte{42}, 32)).WithEncryptionAlgorithm(algorithm)
			db := seedDisjointL0(t, opts, 4, 32)
			var before []TableInfo
			for _, tbl := range db.Tables() {
				if tbl.Level == 0 {
					before = append(before, tbl)
				}
			}
			require.NotEmpty(t, before)

			require.NoError(t, db.DropPrefix([]byte("drop/"), []byte("missing/")))
			after := db.Tables()
			require.Len(t, after, len(before))
			for i, tbl := range after {
				require.Equal(t, before[i].ID, tbl.ID, "unrelated SST must not be rewritten")
				require.Zero(t, tbl.Level)
			}
			require.NoError(t, db.Close())

			// Reopen through the normal reader and check the surviving and
			// deleted key, including the published manifest state.
			db, err := Open(opts)
			require.NoError(t, err)
			defer func() { require.NoError(t, db.Close()) }()
			require.NoError(t, db.View(func(tx *Txn) error {
				_, err := tx.Get([]byte("drop/key"))
				require.ErrorIs(t, err, ErrKeyNotFound)
				item, err := tx.Get([]byte("retain/0000"))
				require.NoError(t, err)
				value, err := item.ValueCopy(nil)
				require.Equal(t, bytes.Repeat([]byte("v"), 32), value)
				return err
			}))
		})
	}
}

func seedDisjointL0(t testing.TB, opts Options, count, valueSize int) *DB {
	t.Helper()
	db, err := Open(opts.WithCompactL0OnClose(true))
	require.NoError(t, err)
	require.NoError(t, db.Update(func(tx *Txn) error {
		return tx.Set([]byte("drop/key"), []byte("to remove"))
	}))
	require.NoError(t, db.Close())

	db, err = Open(opts.WithCompactL0OnClose(false))
	require.NoError(t, err)
	value := bytes.Repeat([]byte("v"), valueSize)
	for i := 0; i < count; i++ {
		key := []byte(fmt.Sprintf("retain/%04d", i))
		require.NoError(t, db.Update(func(tx *Txn) error { return tx.Set(key, value) }))
	}
	require.NoError(t, db.Close())
	db, err = Open(opts.WithCompactL0OnClose(false))
	require.NoError(t, err)
	return db
}

func TestL0CompactionSelectsAllVersionsAtRangeBoundary(t *testing.T) {
	opts := DefaultOptions("").WithNumCompactors(0)
	runBadgerTest(t, &opts, func(t *testing.T, db *DB) {
		createAndOpen(db, []keyValVersion{{"a", "a", 1, 0}, {"b", "old", 1, 0}}, 0)
		createAndOpen(db, []keyValVersion{{"b", "new", 2, 0}, {"c", "c", 2, 0}}, 0)
		createAndOpen(db, []keyValVersion{{"ca", "not overlapping", 3, 0}}, 0)

		cd := compactDef{thisLevel: db.lc.levels[0], nextLevel: db.lc.levels[1]}
		require.True(t, db.lc.fillTablesL0ToLbase(&cd))
		defer db.lc.cstatus.delete(cd)
		require.Len(t, cd.top, 2)
		require.Equal(t, "a", string(y.ParseKey(cd.thisRange.left)))
		require.Equal(t, "c", string(y.ParseKey(cd.thisRange.right)))
		require.Equal(t, ^uint64(0), y.ParseTs(cd.thisRange.left))
		require.Zero(t, y.ParseTs(cd.thisRange.right))
	})
}

func BenchmarkSelectOverlappingL0(b *testing.B) {
	db, err := Open(DefaultOptions(b.TempDir()).WithLogger(nil).WithNumCompactors(0))
	require.NoError(b, err)
	defer func() { require.NoError(b, db.Close()) }()
	for i := 1; i <= 24; i++ {
		createAndOpen(db, []keyValVersion{{"a", "a", i, 0}, {"z", "z", i, 0}}, 0)
	}
	b.ReportAllocs()
	for b.Loop() {
		cd := compactDef{thisLevel: db.lc.levels[0], nextLevel: db.lc.levels[1]}
		if !db.lc.fillTablesL0ToLbase(&cd) || len(cd.top) != 24 {
			b.Fatal("did not select the overlapping L0 tables")
		}
		db.lc.cstatus.delete(cd)
	}
}

func BenchmarkDropPrefixDisjointL0(b *testing.B) {
	root := b.TempDir()
	var written int64
	for b.Loop() {
		b.StopTimer()
		dir, err := os.MkdirTemp(root, "drop-")
		require.NoError(b, err)
		opts := DefaultOptions(dir).WithLogger(nil).WithNumCompactors(0).
			WithCompression(options.None).WithMetricsEnabled(true)
		db := seedDisjointL0(b, opts, 2048, 2048)
		before := compactionBytesWritten(b)
		b.StartTimer()
		require.NoError(b, db.DropPrefix([]byte("drop/")))
		b.StopTimer()
		written += compactionBytesWritten(b) - before
		require.NoError(b, db.Close())
		require.NoError(b, os.RemoveAll(dir))
		b.StartTimer()
	}
	b.ReportMetric(float64(written)/float64(b.N), "compacted-B/op")
}

func compactionBytesWritten(t testing.TB) int64 {
	t.Helper()
	var total int64
	expvar.Get(y.BADGER_METRIC_PREFIX + "write_bytes_compaction").(*expvar.Map).Do(func(kv expvar.KeyValue) {
		value, err := strconv.ParseInt(kv.Value.String(), 10, 64)
		require.NoError(t, err)
		total += value
	})
	return total
}
