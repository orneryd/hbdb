package badger

import (
	"errors"
	"sync"

	"github.com/dgraph-io/badger/v4/fb"
	"github.com/dgraph-io/badger/v4/table"
	"github.com/dgraph-io/badger/v4/y"
	"github.com/dgraph-io/ristretto/v2"
)

// ReadCache owns a shared cache for decoded SST blocks and encrypted table
// indexes. The configured capacities apply to all attached databases together.
// Cache storage is allocated at the first open and released at the last close.
// Use NewReadCache for fixed capacities, or a zero ReadCache to take the
// capacities from the first attached database's options. Attach every database
// that should share the budget with Options.WithSharedReadCache.
type ReadCache struct {
	mu                           sync.Mutex
	blockCapacity, indexCapacity int64
	users                        int
	blocks                       *ristretto.Cache[[]byte, *table.Block]
	indexes                      *ristretto.Cache[uint64, *fb.TableIndex]
}

// NewReadCache configures a shared read cache. Both capacities must be positive.
// The index cache is required by encrypted stores, including those opened later.
func NewReadCache(blockCapacity, indexCapacity int64) (*ReadCache, error) {
	if blockCapacity <= 0 || indexCapacity <= 0 {
		return nil, errors.New("shared read cache capacities must be positive")
	}
	return &ReadCache{blockCapacity: blockCapacity, indexCapacity: indexCapacity}, nil
}

func newReadCaches(opt Options) (*ristretto.Cache[[]byte, *table.Block], *ristretto.Cache[uint64, *fb.TableIndex], error) {
	var blocks *ristretto.Cache[[]byte, *table.Block]
	var indexes *ristretto.Cache[uint64, *fb.TableIndex]
	var err error
	if opt.BlockCacheSize > 0 {
		config := ristretto.Config[[]byte, *table.Block]{
			NumCounters: max(1, opt.BlockCacheSize/int64(max(1, opt.BlockSize))) * 8,
			MaxCost:     opt.BlockCacheSize,
			BufferItems: 256, // Batch policy updates from dense SST point reads.
			Metrics:     true,
			OnExit:      table.BlockEvictHandler,
		}
		blocks, err = ristretto.NewCache(&config)
		if err != nil {
			return nil, nil, y.Wrap(err, "failed to create data cache")
		}
	}
	if opt.IndexCacheSize > 0 {
		// Index size is around 5% of the table size.
		indexSize := max(1, opt.MemTableSize/20)
		config := ristretto.Config[uint64, *fb.TableIndex]{
			NumCounters: max(1, opt.IndexCacheSize/indexSize) * 8,
			MaxCost:     opt.IndexCacheSize,
			BufferItems: 64,
			Metrics:     true,
		}
		indexes, err = ristretto.NewCache(&config)
		if err != nil {
			blocks.Close()
			return nil, nil, y.Wrap(err, "failed to create index cache")
		}
	}
	return blocks, indexes, nil
}

func (c *ReadCache) attach(db *DB) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.users == 0 {
		opt := db.opt
		if c.blockCapacity > 0 {
			opt.BlockCacheSize, opt.IndexCacheSize = c.blockCapacity, c.indexCapacity
		}
		if opt.BlockCacheSize <= 0 || opt.IndexCacheSize <= 0 {
			return errors.New("shared read cache capacities must be positive")
		}
		var err error
		c.blocks, c.indexes, err = newReadCaches(opt)
		if err != nil {
			return err
		}
	}
	c.users++
	db.blockCache, db.indexCache = c.blocks, c.indexes
	return nil
}

func (c *ReadCache) release() {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.users--
	if c.users == 0 {
		c.blocks.Close()
		c.indexes.Close()
		c.blocks, c.indexes = nil, nil
	}
}

func (db *DB) closeReadCaches() {
	if db.opt.sharedReadCache != nil {
		if db.blockCache != nil {
			db.opt.sharedReadCache.release()
		}
		return
	}
	db.blockCache.Close()
	db.indexCache.Close()
}
