package cache

import (
	"container/list"
	"sync"
	"time"
)

const (
	InfinityTTL time.Duration = -1
	UnsetTTL    time.Duration = 0
)

type Data[K comparable, V any] struct {
	key  K
	data V
	ttl  time.Time
}

type Cache[K comparable, V any] struct {
	cache      map[K]*list.Element
	data       *list.List
	max        int
	defaultTTL time.Duration
	mutex      sync.Mutex
	clock      clock
	cleaner    cleaner
	clone      func(object V) V
}

type cleaner struct {
	ticker *time.Ticker
	stop   chan struct{}
	once   sync.Once
	wg     sync.WaitGroup
}

func NewCache[K comparable, V any](max int, clone func(object V) V) *Cache[K, V] {
	return newCache[K, V](max, realClock{}, clone)
}

func newCache[K comparable, V any](max int, clk clock, clone func(object V) V) *Cache[K, V] {
	cl := clone
	if clone == nil {
		cl = func(object V) V {
			return object
		}
	}
	cache := &Cache[K, V]{
		cache:      make(map[K]*list.Element),
		data:       list.New(),
		max:        max,
		defaultTTL: time.Minute * 30,
		clock:      clk,
		cleaner: cleaner{ticker: time.NewTicker(5 * time.Second),
			stop: make(chan struct{}),
		},
		clone: cl,
	}
	cache.cleaner.wg.Add(1)
	go func() {
		defer cache.cleaner.wg.Done()
		for {
			select {
			case <-cache.cleaner.ticker.C:
				cache.removeExpired()
			case <-cache.cleaner.stop:
				return
			}

		}
	}()
	return cache
}

func (c *Cache[K, V]) removeExpired() {
	currentTime := c.clock.Now()
	c.mutex.Lock()
	defer c.mutex.Unlock()
	for k, v := range c.cache {
		switch {
		case v.Value.(Data[K, V]).ttl.IsZero():
		case currentTime.After(v.Value.(Data[K, V]).ttl):
			delete(c.cache, k)
			c.data.Remove(v)
		}
	}
}

// Close Полностью закрывает кэш как на запись так и на чтение
func (c *Cache[K, V]) Close() {
	c.cleaner.once.Do(func() {
		c.cleaner.ticker.Stop()
		close(c.cleaner.stop)
		c.cleaner.wg.Wait()
	})
}

// Set сохраняет копию data под ключом key.
// TTL == InfinityTTL — запись не истекает.
// TTL > 0 — запись истекает через ttl.
// Любое другое значение — запись истекает через defaultTTL (30 минут).
// После Close ничего не делает.
// Проверяет наличие просроченных из 5 случайных элементов и удаляет 1 если найдет
// Если не попал в просроченный, то удаляет последний в списке - может вылететь живая запись
func (c *Cache[K, V]) Set(key K, data V, ttl time.Duration) {
	if c.closed() {
		return
	}
	c.mutex.Lock()
	oldPtr := c.cache[key]
	if oldPtr == nil && c.data.Len() == c.max {
		i := 0
		deleted := false
		currentTime := c.clock.Now()
		for _, val := range c.cache {
			if i == 5 {
				break
			}
			switch {
			case val.Value.(Data[K, V]).ttl.IsZero():
			case currentTime.After(val.Value.(Data[K, V]).ttl):
				delete(c.cache, val.Value.(Data[K, V]).key)
				c.data.Remove(val)
				deleted = true
			}
			if deleted {
				break
			}
			i++
		}
		if !deleted {
			ptr := c.data.Back()
			if ptr != nil {
				delete(c.cache, ptr.Value.(Data[K, V]).key)
				c.data.Remove(ptr)
			}
		}
	}

	item := Data[K, V]{
		data: c.clone(data),
		key:  key,
	}

	switch {
	case ttl == InfinityTTL:
	case ttl > UnsetTTL:
		item.ttl = c.clock.Now().Add(ttl)
	default:
		item.ttl = c.clock.Now().Add(c.defaultTTL)
	}

	if oldPtr != nil {
		c.data.Remove(oldPtr)
	}

	ptr := c.data.PushFront(item)
	c.cache[key] = ptr

	c.mutex.Unlock()
}

// Get Дает элемент и существует ли он
// Если кэш закрыт, то им нельзя пользоваться
func (c *Cache[K, V]) Get(key K) (V, bool) {
	var zero V
	if c.closed() {
		return zero, false
	}

	c.mutex.Lock()
	defer c.mutex.Unlock()
	refToItem, exist := c.cache[key]

	if !exist {
		return zero, false
	}

	item := refToItem.Value.(Data[K, V])

	if !item.ttl.IsZero() && c.clock.Now().After(item.ttl) {
		delete(c.cache, key)
		c.data.Remove(refToItem)
		return zero, false
	}
	c.data.MoveToFront(refToItem)
	return c.clone(item.data), exist
}

// Delete Удаляет элемент кэша
// Если кэш закрыт, то им нельзя пользоваться
func (c *Cache[K, V]) Delete(key K) {
	if c.closed() {
		return
	}

	c.mutex.Lock()
	ptr := c.cache[key]
	if ptr != nil {
		c.data.Remove(c.cache[key])
		delete(c.cache, key)
	}
	c.mutex.Unlock()
}

// Len Возвращает даже те, что просрочены
// Если кэш закрыт, то им нельзя пользоваться
func (c *Cache[K, V]) Len() int {
	if c.closed() {
		return 0
	}
	c.mutex.Lock()
	defer c.mutex.Unlock()
	return len(c.cache)
}

func (c *Cache[K, V]) closed() bool {

	select {
	case <-c.cleaner.stop:
		return true
	default:
		return false
	}
}

type clock interface {
	Now() time.Time
}

type realClock struct{}

func (realClock) Now() time.Time { return time.Now() }
