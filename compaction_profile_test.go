/*
 * SPDX-FileCopyrightText: © 2017-2026 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

package badger

import (
	"bytes"
	"fmt"
	"math/rand"
	"testing"

	"github.com/dgraph-io/badger/v4/options"
	"github.com/stretchr/testify/require"
)

// BenchmarkInlineCompaction measures a forced L0 merge of interleaved keys
// with inline document bodies and deterministic, high-entropy vector bytes.
// Reuse the fixed SST inputs and release each output after the timed merge.
func BenchmarkInlineCompaction(b *testing.B) {
	for _, tc := range []struct {
		name   string
		codec  options.CompressionType
		cipher EncryptionAlgorithm
	}{
		{"PlainSnappy", options.Snappy, EncryptionAES},
		{"AESSnappy", options.Snappy, EncryptionAES},
		{"XChaChaSnappy", options.Snappy, EncryptionXChaCha20Poly1305},
		{"AESUncompressed", options.None, EncryptionAES},
		{"XChaChaUncompressed", options.None, EncryptionXChaCha20Poly1305},
	} {
		b.Run(tc.name, func(b *testing.B) {
			const inputs, perInput, vectorSize = 3, 704, 8192
			opts := DefaultOptions(b.TempDir()).WithLogger(nil).WithNumCompactors(0).
				WithCompactL0OnClose(false).WithCompression(tc.codec).
				WithIndexCacheSize(32 << 20).WithBlockCacheSize(64 << 20).
				WithValueThreshold(64 << 10)
			if tc.name != "PlainSnappy" {
				opts = opts.WithEncryptionKey(bytes.Repeat([]byte{0x71}, 32)).
					WithEncryptionAlgorithm(tc.cipher)
			}
			random := rand.New(rand.NewSource(1))
			for g := 0; g < inputs; g++ {
				db, err := Open(opts)
				require.NoError(b, err)
				require.NoError(b, db.Update(func(tx *Txn) error {
					for i := 0; i < perInput; i++ {
						key := []byte(fmt.Sprintf("tenant:node:%08d", i*inputs+g))
						value := make([]byte, vectorSize+256)
						_, _ = random.Read(value[:vectorSize])
						copy(value[vectorSize:], bytes.Repeat([]byte("document"), 32))
						if err := tx.Set(key, value); err != nil {
							return err
						}
					}
					return nil
				}))
				require.NoError(b, db.Close())
			}
			db, err := Open(opts)
			require.NoError(b, err)
			defer func() { require.NoError(b, db.Close()) }()
			require.Len(b, db.lc.levels[0].tables, inputs)
			cd := compactDef{thisLevel: db.lc.levels[0], nextLevel: db.lc.levels[1],
				top: db.lc.levels[0].tables, t: db.lc.levelTargets(), splits: []keyRange{{}}}
			b.SetBytes(inputs * perInput * (vectorSize + 256))
			b.ReportAllocs()
			for b.Loop() {
				out, release, err := db.lc.compactBuildTables(0, cd)
				if err != nil {
					b.Fatal(err)
				}
				if len(out) == 0 {
					b.Fatal("compaction created no output")
				}
				if err := release(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
