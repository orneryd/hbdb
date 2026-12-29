/*
 * SPDX-FileCopyrightText: © 2017-2026 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

package table

import (
	"crypto/aes"
	"crypto/cipher"
	"encoding/binary"
	"sync"
)

type encryptedRecordKind byte

const (
	encryptedDataBlock encryptedRecordKind = iota
	encryptedTableIndex
)

const tableIndexOrdinal = ^uint32(0)

// The kind separates blocks from indexes; the ordinal prevents ciphertext
// blocks from being silently exchanged within an SST.
func encryptedRecordAAD(kind encryptedRecordKind, ordinal uint32) [5]byte {
	var aad [5]byte
	aad[0] = byte(kind)
	binary.BigEndian.PutUint32(aad[1:], ordinal)
	return aad
}

// tableAES prepares one immutable AES key schedule per SST reader or builder.
// Each record still uses a fresh CTR stream with its own IV.
type tableAES struct {
	once  sync.Once
	block cipher.Block
	err   error
}

func (a *tableAES) xor(dst, src, key, iv []byte) error {
	a.once.Do(func() {
		a.block, a.err = aes.NewCipher(key)
	})
	if a.err != nil {
		return a.err
	}
	cipher.NewCTR(a.block, iv).XORKeyStream(dst, src)
	return nil
}
