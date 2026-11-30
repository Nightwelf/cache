package cache

import (
	"errors"
	"hash/maphash"
	"time"
)

// ShardedCache - хранилище шардов.
type ShardedCache[K comparable, V any] struct {
	shards []*Cache[K, V]
	seed   maphash.Seed
}

// NewShardedCache при успешном выполнении возвращает шардированный кэш, при провале - ошибку.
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

// selectShard выбрать шард по ключу элемента.
func (s *ShardedCache[K, V]) selectShard(key K) *Cache[K, V] {
	selected := maphash.Comparable(s.seed, key) % uint64(len(s.shards))
	return s.shards[selected]
}

// Close Полностью закрывает шардированный кэш как на запись, так и на чтение.
func (s *ShardedCache[K, V]) Close() {
	for _, shard := range s.shards {
		shard.Close()
	}
}

// Set сохраняет копию data под ключом key.
// TTL == InfinityTTL — запись не истекает.
// TTL > 0 — запись истекает через ttl.
// Любое другое значение — запись истекает через config.DefaultTTL (30 минут).
// Если шардированный кэш закрыт Close, то после вызова ничего не произойдет.
// Проверяет наличие просроченных в шарде, в который попал элемент, из 5 случайных элементов и удаляет 1 если найдет.
// Если не попал в просроченный, то удаляет последний в списке - может вылететь живая запись.
func (s *ShardedCache[K, V]) Set(key K, data V, ttl time.Duration) {
	shard := s.selectShard(key)
	shard.Set(key, data, ttl)
}

// Get Дает элемент и существует ли он.
// Если шардированный кэш закрыт Close, то после вызова вернет нулевое значение V и false.
func (s *ShardedCache[K, V]) Get(key K) (V, bool) {
	shard := s.selectShard(key)
	return shard.Get(key)

}

// Delete Удаляет элемент шардированного кэша.
// Если шардированный кэш закрыт Close, то после вызова ничего не произойдет.
func (s *ShardedCache[K, V]) Delete(key K) {
	shard := s.selectShard(key)
	shard.Delete(key)
}

// Len количество записей кэша. Возвращает даже те, что просрочены.
// Если шардированный кэш закрыт Close, то после вызова вернет 0.
func (s *ShardedCache[K, V]) Len() int {
	l := 0
	for i := range s.shards {
		l += s.shards[i].Len()
	}
	return l
}
