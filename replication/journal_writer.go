/*
 * SPDX-FileCopyrightText: © 2026 HBDB contributors
 * SPDX-License-Identifier: Apache-2.0
 */

// Package replication provides embedded replication machinery for HBDB consumers.
package replication

import (
	"fmt"
	"sync"
	"time"
)

// JournalWriter batches a FIFO queue for a single replication journal consumer.
// The caller owns admission, append, barrier handling, and disk synchronization.
type JournalWriter[T any] struct {
	queue    <-chan T
	limit    int
	interval time.Duration

	mu    sync.Mutex
	batch []T
}

// NewJournalWriter configures bounded batch size during operation and a
// periodic flush. Shutdown can flush a larger batch to drain the finite queue
// after the caller seals admission.
func NewJournalWriter[T any](queue <-chan T, limit int, interval time.Duration) (*JournalWriter[T], error) {
	if queue == nil || limit < 1 || interval <= 0 {
		return nil, fmt.Errorf("replication journal writer requires a queue, positive batch limit, and positive interval")
	}
	return &JournalWriter[T]{
		queue: queue, limit: limit, interval: interval,
		batch: make([]T, 0, limit),
	}, nil
}

// Pending reports the number of collected entries awaiting a flush. Entries
// still in the channel or already passed to the flush callback are excluded.
func (w *JournalWriter[T]) Pending() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.batch)
}

// Run consumes the queue and calls flush synchronously with each nonempty FIFO
// batch. Call Run once. The callback must finish using the slice before it
// returns. Close stop only after sealing admission and joining active sends.
// Run then drains every accepted entry before returning. Closing the queue
// also finishes Run after flushing its remaining entries.
func (w *JournalWriter[T]) Run(stop <-chan struct{}, flush func([]T)) {
	ticker := time.NewTicker(w.interval)
	defer ticker.Stop()

	for {
		select {
		case <-stop:
			w.flush(true, flush)
			return
		case item, ok := <-w.queue:
			if !ok {
				w.flush(false, flush)
				return
			}
			w.mu.Lock()
			w.batch = append(w.batch, item)
			full := len(w.batch) >= w.limit
			w.mu.Unlock()
			if full {
				w.flush(false, flush)
			}
		case <-ticker.C:
			w.flush(false, flush)
		}
	}
}

func (w *JournalWriter[T]) flush(drain bool, write func([]T)) {
	w.mu.Lock()
	if drain {
		w.drain()
	}
	batch := w.batch
	w.batch = w.batch[:0]
	w.mu.Unlock()

	if len(batch) != 0 {
		write(batch)
		clear(batch)
	}
}

// drain runs with mu held after admission is sealed.
func (w *JournalWriter[T]) drain() {
	for {
		select {
		case item, ok := <-w.queue:
			if !ok {
				return
			}
			w.batch = append(w.batch, item)
		default:
			return
		}
	}
}
