package cache

import (
	"errors"
	"hash/maphash"
	"time"
)

type ShardedCache[K comparable, V any] struct {
	shards []*Cache[K, V]
	seed   maphash.Seed
}

func NewShardedCache[K comparable, V any](shardsCount int, config ConfigCache, clone func(object V) V) (*ShardedCache[K, V], error) {
	if shardsCount <= 0 {
		return nil, errors.New("shards count must be greater than zero")
	}

	validConfig, err := validateConfig(config)
	if err != nil {
		return nil, err
	}

	k := validConfig.Capacity % shardsCount
	if k != 0 {
		validConfig.Capacity = (validConfig.Capacity + (shardsCount - k)) / shardsCount
	} else {
		validConfig.Capacity = validConfig.Capacity / shardsCount
	}

	s := ShardedCache[K, V]{
		seed: maphash.MakeSeed(),
	}

	for range shardsCount {
		c, err := NewCache[K, V](validConfig, clone)
		if err != nil {
			s.Close()
			return nil, err
		}
		s.shards = append(s.shards, c)
	}

	return &s, nil
}

func (s *ShardedCache[K, V]) selectShard(key K) *Cache[K, V] {
	selected := maphash.Comparable(s.seed, key) % uint64(len(s.shards))
	return s.shards[selected]
}

func (s *ShardedCache[K, V]) Close() {
	for _, shard := range s.shards {
		shard.Close()
	}
}

func (s *ShardedCache[K, V]) Set(key K, data V, ttl time.Duration) {
	shard := s.selectShard(key)
	shard.Set(key, data, ttl)
}

func (s *ShardedCache[K, V]) Get(key K) (V, bool) {
	shard := s.selectShard(key)
	return shard.Get(key)

}

func (s *ShardedCache[K, V]) Delete(key K) {
	shard := s.selectShard(key)
	shard.Delete(key)
}

func (s *ShardedCache[K, V]) Len() int {
	l := 0
	for i := range s.shards {
		l += s.shards[i].Len()
	}
	return l
}
