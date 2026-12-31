/*
 * SPDX-FileCopyrightText: © 2026 HBDB contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package replication_test

import (
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/orneryd/hbdb/replication"
)

func TestJournalWriterBatchesAndDrainsInFIFOOrder(t *testing.T) {
	queue := make(chan int, 4)
	writer, err := replication.NewJournalWriter(queue, 2, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	stop := make(chan struct{})
	done := make(chan struct{})
	batches := make(chan []int, 4)
	release := make(chan struct{})
	go func() {
		defer close(done)
		writer.Run(stop, func(batch []int) {
			batches <- slices.Clone(batch)
			<-release
		})
	}()
	t.Cleanup(func() {
		select {
		case <-stop:
		default:
			close(stop)
		}
		close(release)
		receive(t, done)
	})
	queue <- 1
	queue <- 2
	if batch := receive(t, batches); !reflect.DeepEqual(batch, []int{1, 2}) {
		t.Fatalf("first batch = %v", batch)
	}
	queue <- 3
	queue <- 4
	queue <- 5
	close(stop)
	release <- struct{}{}
	var got []int
	for len(got) < 3 {
		got = append(got, receive(t, batches)...)
		release <- struct{}{}
	}
	if !reflect.DeepEqual(got, []int{3, 4, 5}) {
		t.Fatalf("final entries = %v", got)
	}
	receive(t, done)
}

func TestJournalWriterPeriodicallyFlushesPartialBatch(t *testing.T) {
	queue := make(chan int, 1)
	writer, err := replication.NewJournalWriter(queue, 10, time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	batches := make(chan []int, 1)
	go func() {
		defer close(done)
		writer.Run(nil, func(batch []int) {
			batches <- slices.Clone(batch)
		})
	}()
	defer func() {
		close(queue)
		receive(t, done)
	}()
	queue <- 1
	if batch := receive(t, batches); !reflect.DeepEqual(batch, []int{1}) {
		t.Fatalf("partial batch = %v", batch)
	}
}

func receive[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for journal writer")
		var zero T
		return zero
	}
}
