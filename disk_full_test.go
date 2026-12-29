/*
 * SPDX-FileCopyrightText: © 2017-2026 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

package badger

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4/table"
	"github.com/dgraph-io/badger/v4/y"
	"github.com/stretchr/testify/require"
)

func TestCloseKeepsWALOnFlushFailure(t *testing.T) {
	dir := t.TempDir()
	opts := DefaultOptions(dir).WithLogger(nil).WithCompactL0OnClose(false)
	db, err := Open(opts)
	require.NoError(t, err)
	require.NoError(t, db.FlushError())
	key := []byte("persist")
	value := []byte("value")
	require.NoError(t, db.Update(func(tx *Txn) error { return tx.Set(key, value) }))
	// Refuse every SST creation until shutdown has completed.
	for i := uint64(0); i < 8; i++ {
		path := table.NewFilename(db.lc.nextFileID.Load()+i, dir)
		require.NoError(t, os.Mkdir(path, 0700))
	}
	closed := make(chan error, 1)
	go func() { closed <- db.Close() }()
	select {
	case err := <-closed:
		require.ErrorContains(t, err, ".sst")
		require.ErrorContains(t, db.FlushError(), ".sst")
	case <-time.After(15 * time.Second):
		t.Fatal("persistent table creation error prevented Close")
	}
	blocked, err := filepath.Glob(filepath.Join(dir, "*.sst"))
	require.NoError(t, err)
	for _, path := range blocked {
		require.NoError(t, os.Remove(path))
	}
	db, err = Open(opts)
	require.NoError(t, err)
	require.NoError(t, db.View(func(tx *Txn) error {
		it, err := tx.Get(key)
		if err != nil {
			return err
		}
		got, err := it.ValueCopy(nil)
		require.Equal(t, value, got)
		return err
	}))
	require.NoError(t, db.Close())
}

func TestDropPrefixPreservesActiveMemtableOnFileFailure(t *testing.T) {
	for _, file := range []string{"sst", "mem"} {
		t.Run(file, func(t *testing.T) {
			dir := t.TempDir()
			opts := DefaultOptions(dir).WithLogger(nil).WithCompactL0OnClose(false).WithSyncWrites(true)
			db, err := Open(opts)
			require.NoError(t, err)
			put := func(key string) {
				require.NoError(t, db.Update(func(tx *Txn) error { return tx.Set([]byte(key), []byte(key)) }))
			}
			check := func(key string, want error) {
				require.ErrorIs(t, db.View(func(tx *Txn) error {
					item, err := tx.Get([]byte(key))
					if err != nil {
						return err
					}
					value, err := item.ValueCopy(nil)
					require.Equal(t, key, string(value))
					return err
				}), want)
			}
			put("discard/item")
			put("keep/item")
			active := db.mt
			refused := table.NewFilename(db.lc.nextFileID.Load(), dir)
			if file == "mem" {
				refused = db.mtFilePath(db.nextMemFid)
			}
			require.NoError(t, os.Mkdir(refused, 0700))
			require.ErrorContains(t, db.DropPrefix([]byte("discard/")), refused)
			require.NoError(t, os.Remove(refused))
			require.Same(t, active, db.mt)
			require.NotContains(t, db.imm, active)
			check("keep/item", nil)
			check("discard/item", nil)
			put("keep/after-error")
			require.NoError(t, db.Close())
			db, err = Open(opts)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, db.Close()) })
			check("discard/item", nil)
			check("keep/item", nil)
			check("keep/after-error", nil)
			require.NoError(t, db.DropPrefix([]byte("discard/")))
			check("discard/item", ErrKeyNotFound)
			check("keep/item", nil)
		})
	}
}

func TestOpenKeepsCommittedDataBesideEmptyMemtable(t *testing.T) {
	dir := t.TempDir()
	opts := DefaultOptions(dir).WithLogger(nil).WithCompactL0OnClose(false).WithSyncWrites(true)
	db, err := Open(opts)
	require.NoError(t, err)
	key := []byte("persist")
	require.NoError(t, db.Update(func(tx *Txn) error { return tx.Set(key, key) }))
	retired := db.mtFilePath(db.nextMemFid + 1)
	require.NoError(t, db.Close())
	require.NoError(t, os.WriteFile(retired, nil, 0600))
	for _, readOnly := range []bool{true, false} {
		db, err := Open(opts.WithReadOnly(readOnly))
		require.NoError(t, err)
		require.NoError(t, db.View(func(tx *Txn) error {
			item, err := tx.Get(key)
			if err != nil {
				return err
			}
			value, err := item.ValueCopy(nil)
			require.Equal(t, key, value)
			return err
		}))
		require.NoError(t, db.Close())
		if readOnly {
			require.FileExists(t, retired)
		} else {
			require.NoFileExists(t, retired)
		}
	}
}

func TestDropPrefixReportsFailedLevelZeroRewrite(t *testing.T) {
	dir := t.TempDir()
	opts := DefaultOptions(dir).WithLogger(nil).WithNumCompactors(0).WithCompactL0OnClose(false)
	db, err := Open(opts)
	require.NoError(t, err)
	require.NoError(t, db.Update(func(tx *Txn) error {
		if err := tx.Set([]byte("drop/item"), []byte("discard")); err != nil {
			return err
		}
		return tx.Set([]byte("keep/item"), []byte("keep"))
	}))
	require.NoError(t, db.Close())
	db, err = Open(opts)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	refused := table.NewFilename(db.lc.nextFileID.Load(), dir)
	require.NoError(t, os.Mkdir(refused, 0700))
	err = db.DropPrefix([]byte("drop/"))
	require.NoError(t, os.Remove(refused))
	require.ErrorContains(t, err, refused)
	require.NoError(t, db.DropPrefix([]byte("drop/")))
	require.NoError(t, db.View(func(tx *Txn) error {
		_, err := tx.Get([]byte("drop/item"))
		require.ErrorIs(t, err, ErrKeyNotFound)
		_, err = tx.Get([]byte("keep/item"))
		return err
	}))
}

func TestRefusedMemtableRotationKeepsCommittedPrefix(t *testing.T) {
	dir := t.TempDir()
	opt := DefaultOptions(dir).WithLogger(nil).WithCompactL0OnClose(false).WithSyncWrites(true).
		WithMemTableSize(1 << 20).WithValueThreshold(65536)
	db, err := Open(opt)
	require.NoError(t, err)
	// Fill the current memtable to one entry short of rotation.
	payload := make([]byte, 32<<10)
	for i := 0; db.mt.sl.MemSize() < opt.MemTableSize-int64(len(payload)); i++ {
		key := y.KeyWithTs([]byte(fmt.Sprint(i)), 1)
		require.NoError(t, db.mt.Put(key, y.ValueStruct{Value: payload}))
	}
	require.False(t, db.mt.isFull())
	refused := db.mtFilePath(db.nextMemFid)
	require.NoError(t, os.Mkdir(refused, 0700))
	reqs := make([]*request, 2)
	for i, key := range []string{"accepted", "refused"} {
		reqs[i] = &request{Entries: []*Entry{{Key: y.KeyWithTs([]byte(key), 1), Value: payload}}}
		reqs[i].Wg.Add(1)
	}
	require.Error(t, db.writeRequests(reqs))
	require.NoError(t, reqs[0].Err)
	require.ErrorContains(t, reqs[1].Err, refused)
	require.NotNil(t, db.mt)
	require.False(t, db.mt.walSyncPending)
	require.NoError(t, os.Remove(refused))
	require.NoError(t, db.Close())
	db, err = Open(opt)
	require.NoError(t, err)
	require.NoError(t, db.View(func(tx *Txn) error {
		_, err := tx.Get([]byte("refused"))
		require.ErrorIs(t, err, ErrKeyNotFound)
		_, err = tx.Get([]byte("accepted"))
		return err
	}))
	require.NoError(t, db.Close())
}

// A previous recovery may already have written this filename. Retry with a
// fresh file ID without opening, truncating or replacing the colliding file.
func TestClosePreservesOccupiedTableFile(t *testing.T) {
	dir := t.TempDir()
	opts := DefaultOptions(dir).WithLogger(nil).WithCompactL0OnClose(false)
	db, err := Open(opts)
	require.NoError(t, err)
	require.NoError(t, db.Update(func(tx *Txn) error { return tx.Set([]byte("key"), []byte("body")) }))
	existing := table.NewFilename(db.lc.nextFileID.Load(), dir)
	marker := []byte("prior table")
	require.NoError(t, os.WriteFile(existing, marker, 0600))
	require.NoError(t, db.Close())
	data, err := os.ReadFile(existing)
	require.NoError(t, err)
	require.Equal(t, marker, data)
	files, err := filepath.Glob(filepath.Join(dir, "*.sst"))
	require.NoError(t, err)
	require.Len(t, files, 2)
}
