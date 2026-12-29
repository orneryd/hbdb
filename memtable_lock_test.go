/*
 * SPDX-FileCopyrightText: © 2017-2026 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

package badger

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4/y"
	"github.com/stretchr/testify/require"
)

func TestReadersProceedWhileNextMemtableWALWaitsForKey(t *testing.T) {
	t.Run("publish", func(t *testing.T) { testReadersDuringMemtableRotation(t, false) })
	t.Run("flush fails", func(t *testing.T) { testReadersDuringMemtableRotation(t, true) })
}

func testReadersDuringMemtableRotation(t *testing.T, failFlush bool) {
	t.Helper()
	opts := DefaultOptions(t.TempDir()).WithLogger(nil).WithMemTableSize(1 << 20).
		WithIndexCacheSize(8 << 20).WithValueThreshold(64 << 10).WithSyncWrites(true).
		WithEncryptionKey(bytes.Repeat([]byte{0x42}, 32))
	db, err := OpenManaged(opts)
	require.NoError(t, err)
	defer func() {
		if !db.IsClosed() {
			require.NoError(t, db.Close())
		}
	}()
	writeValue := func(db *DB, version uint64, key, value string) error {
		tx := db.NewTransactionAt(version-1, true)
		defer tx.Discard()
		if err := tx.Set([]byte(key), []byte(value)); err != nil {
			return err
		}
		return tx.CommitAt(version, nil)
	}
	checkValue := func(db *DB, version uint64, key, value string) error {
		tx := db.NewTransactionAt(version, false)
		defer tx.Discard()
		item, err := tx.Get([]byte(key))
		if err != nil {
			return err
		}
		return item.Value(func(got []byte) error {
			if string(got) != value {
				return fmt.Errorf("%s: got %q, want %q", key, got, value)
			}
			return nil
		})
	}
	require.NoError(t, writeValue(db, 1, "seed", "existing"))

	payload := make([]byte, 1024)
	for i := 0; !db.mt.isFull(); i++ {
		key := y.KeyWithTs([]byte(fmt.Sprintf("pad-%06d", i)), 1)
		require.NoError(t, db.mt.Put(key, y.ValueStruct{Value: payload}))
	}

	// Creating the next memtable opens its WAL before looking up the key.
	// Hold the registry lock to pause creation at that point. A reader can
	// read the already published mutable memtable without consulting it.
	path := db.mtFilePath(db.nextMemFid)
	db.registry.Lock()
	locked := true
	defer func() {
		if locked {
			db.registry.Unlock()
		}
	}()
	write := make(chan error, 1)
	go func() {
		write <- writeValue(db, 2, "next", "published")
	}()
	require.Eventually(t, func() bool {
		_, err := os.Stat(path)
		return err == nil
	}, 5*time.Second, time.Millisecond, "writer did not reach WAL creation")

	read := make(chan error, 1)
	go func() { read <- checkValue(db, 1, "seed", "existing") }()
	var blocked bool
	select {
	case err := <-read:
		require.NoError(t, err)
	case <-time.After(time.Second):
		blocked = true
	}

	var flushFailure error
	if failFlush && !blocked {
		// The flusher publishes a terminal flush error under db.lock.
		// Simulate it while this writer is still creating its WAL.
		flushFailure = errors.New("injected memtable flush failure")
		db.lock.Lock()
		db.flushErr.Store(&flushFailure)
		db.lock.Unlock()
	}
	db.registry.Unlock()
	locked = false
	if blocked {
		select {
		case err := <-read:
			require.NoError(t, err)
		case <-time.After(5 * time.Second):
			t.Fatal("read did not resume after releasing the key registry")
		}
	}
	select {
	case err := <-write:
		if flushFailure != nil {
			require.ErrorIs(t, err, flushFailure)
			require.NoFileExists(t, path)
			db.flushErr.Store(nil)
		} else {
			require.NoError(t, err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("write did not finish after key became available")
	}
	require.False(t, blocked, "read waited for the new WAL's key")
	require.NoError(t, db.Close())
	reopened, err := OpenManaged(opts)
	require.NoError(t, err)
	defer func() { require.NoError(t, reopened.Close()) }()
	require.NoError(t, checkValue(reopened, 1, "seed", "existing"))
	if failFlush {
		require.ErrorIs(t, checkValue(reopened, 2, "next", "published"), ErrKeyNotFound)
	} else {
		require.NoError(t, checkValue(reopened, 2, "next", "published"))
	}
}
