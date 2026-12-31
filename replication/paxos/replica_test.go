/*
 * SPDX-FileCopyrightText: © 2026 HBDB contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package paxos

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	badger "github.com/orneryd/hbdb"
	"github.com/stretchr/testify/require"
)

type testNetwork struct {
	mu       sync.RWMutex
	replicas map[string]*Replica
}

func (n *testNetwork) Exchange(ctx context.Context, peer string, request Request) (Response, error) {
	if err := ctx.Err(); err != nil {
		return Response{}, err
	}
	n.mu.RLock()
	defer n.mu.RUnlock()
	replica := n.replicas[peer]
	if replica == nil {
		return Response{}, fmt.Errorf("test voter %s is offline", peer)
	}
	return replica.Handle(request)
}

func (n *testNetwork) remove(t *testing.T, name string) {
	t.Helper()
	n.mu.Lock()
	replica := n.replicas[name]
	delete(n.replicas, name)
	n.mu.Unlock()
	if replica != nil {
		require.NoError(t, replica.Close())
	}
}

type cluster struct {
	directory string
	network   *testNetwork
	opened    map[string]bool
}

func newCluster(t *testing.T) *cluster {
	t.Helper()
	return &cluster{directory: t.TempDir(), opened: make(map[string]bool), network: &testNetwork{replicas: map[string]*Replica{}}}
}

func (c *cluster) start(t *testing.T, name string) *Replica {
	t.Helper()
	r, err := Open(badger.DefaultOptions(filepath.Join(c.directory, name)).WithLogger(nil), Config{
		Group: "cluster", Node: name, Members: []string{"a", "b", "c"}, RPCTimeout: 100 * time.Millisecond, Bootstrap: !c.opened[name],
	}, c.network)
	require.NoError(t, err)
	c.opened[name] = true
	c.network.mu.Lock()
	c.network.replicas[name] = r
	c.network.mu.Unlock()
	t.Cleanup(func() { c.network.remove(t, name) })
	return r
}

func put(id, value string) Command {
	return Command{ID: id, Mutations: []Mutation{{Key: []byte(id), Value: []byte(value)}}}
}

func TestConcurrentIngressSurvivesLossAndRejoins(t *testing.T) {
	cluster := newCluster(t)
	a, b := cluster.start(t, "a"), cluster.start(t, "b")
	cluster.start(t, "c")
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	const each = 8
	errorsFound := make(chan error, 2*each)
	var writers sync.WaitGroup
	for index, r := range []*Replica{a, b} {
		writers.Add(1)
		go func() {
			defer writers.Done()
			for i := range each {
				key := fmt.Sprintf("key-%d-%d", index, i)
				_, err := r.Submit(ctx, put(key, key))
				errorsFound <- err
			}
		}()
	}
	writers.Wait()
	close(errorsFound)
	for err := range errorsFound {
		require.NoError(t, err)
	}

	cluster.network.remove(t, "a")
	slot, err := b.Submit(ctx, put("later", "survived"))
	require.NoError(t, err)
	require.Equal(t, uint64(each*2+1), slot)
	a = cluster.start(t, "a")
	applied, err := a.CatchUp(ctx)
	require.NoError(t, err)
	require.Equal(t, slot, applied)
	for index := range 2 {
		for i := range each {
			key := fmt.Sprintf("key-%d-%d", index, i)
			value, err := a.Get([]byte(key))
			require.NoError(t, err)
			require.Equal(t, key, string(value))
		}
	}
	value, err := a.Get([]byte("later"))
	require.NoError(t, err)
	require.Equal(t, "survived", string(value))
	replayed, err := a.Submit(ctx, put("later", "survived"))
	require.NoError(t, err)
	require.Equal(t, slot, replayed)
	_, err = a.Submit(ctx, put("later", "different"))
	require.ErrorIs(t, err, ErrRequestConflict)
}

func TestRecoversQuorumAcceptedValueAfterRestart(t *testing.T) {
	cluster := newCluster(t)
	a := cluster.start(t, "a")
	b := cluster.start(t, "b")
	cluster.start(t, "c")
	command := put("already-accepted", "first")
	for _, replica := range []*Replica{a, b} {
		response, err := replica.Handle(Request{
			Group: "cluster", Members: voters, From: "a", Action: Accept, Slot: 1,
			Ballot: Ballot{Round: 7, Node: "a"}, Command: &command,
		})
		require.NoError(t, err)
		require.True(t, response.OK)
	}
	cluster.network.remove(t, "a")
	cluster.network.remove(t, "b")
	b = cluster.start(t, "b")
	response, err := b.Handle(Request{
		Group: "cluster", Members: voters, From: "c", Action: Prepare, Slot: 1,
		Ballot: Ballot{Round: 6, Node: "c"},
	})
	require.NoError(t, err)
	require.False(t, response.OK)
	require.Equal(t, Ballot{Round: 7, Node: "a"}, response.Promise)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	slot, err := b.Submit(ctx, put("new-request", "second"))
	require.NoError(t, err)
	require.Equal(t, uint64(2), slot)
	value, err := b.Get([]byte(command.ID))
	require.NoError(t, err)
	require.Equal(t, "first", string(value))
}

func TestMinorityCannotPublish(t *testing.T) {
	cluster := newCluster(t)
	a := cluster.start(t, "a")
	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	_, err := a.Submit(ctx, put("uncommitted", "value"))
	require.ErrorIs(t, err, ErrUnknownOutcome)
	value, err := a.Get([]byte("uncommitted"))
	require.True(t, errors.Is(err, ErrNotFound))
	require.Empty(t, value)
	position, err := a.Applied()
	require.NoError(t, err)
	require.Zero(t, position)
}

func TestPersistentMembershipAndBootstrap(t *testing.T) {
	directory := t.TempDir()
	options := badger.DefaultOptions(directory).WithLogger(nil)
	network := &testNetwork{}
	config := Config{Group: "original", Node: "a", Members: voters}
	_, err := Open(options, config, network)
	require.ErrorContains(t, err, "missing replica state")
	config.Bootstrap = true
	a, err := Open(options, config, network)
	require.NoError(t, err)
	_, err = a.Handle(Request{
		Group: "original", Members: []string{"a", "b", "d"}, From: "b",
		Action: Prepare, Slot: 1, Ballot: Ballot{Round: 1, Node: "b"},
	})
	require.ErrorContains(t, err, "invalid group")
	require.NoError(t, a.Close())
	config.Members = []string{"a", "b", "d"}
	_, err = Open(options, config, network)
	require.ErrorContains(t, err, "existing store belongs to another")
}

func TestBatchLimitsKeepAllVotersAbleToApply(t *testing.T) {
	cluster := newCluster(t)
	config := Config{Group: "cluster", Node: "a", Members: voters, Bootstrap: true}
	options := badger.DefaultOptions(filepath.Join(t.TempDir(), "too-small")).
		WithMemTableSize(2 << 20).WithValueThreshold(1024).WithLogger(nil)
	_, err := Open(options, config, cluster.network)
	require.ErrorContains(t, err, "memtable too small")

	a := cluster.start(t, "a")
	b := cluster.start(t, "b")
	cluster.start(t, "c")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	batch := Command{ID: "batch"}
	for i := range MaxMutations {
		key := []byte(fmt.Sprintf("batch-%d", i))
		batch.Mutations = append(batch.Mutations, Mutation{Key: key, Value: key})
	}
	tooMany := Command{ID: "invalid", Mutations: append(batch.Mutations, Mutation{Key: []byte("extra")})}
	_, err = a.Submit(ctx, tooMany)
	require.ErrorContains(t, err, "mutations")
	slot, err := a.Submit(ctx, batch)
	require.NoError(t, err)
	require.Equal(t, uint64(1), slot)

	_, err = b.CatchUp(ctx)
	require.NoError(t, err)
	for _, mutation := range batch.Mutations {
		value, err := b.Get(mutation.Key)
		require.NoError(t, err)
		require.Equal(t, mutation.Value, value)
	}
}
