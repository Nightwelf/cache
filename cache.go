package cache

import (
	"container/list"
	"slices"
	"sync"
	"time"
)

const (
	InfinityTTL time.Duration = -1
	UnsetTTL    time.Duration = 0
)

type Data struct {
	key  string
	data []byte
	ttl  time.Time
}

type Cache struct {
	cache      map[string]*list.Element
	data       *list.List
	max        int
	defaultTTL time.Duration
	mutex      sync.Mutex
	clock      clock
	cleaner    cleaner
}

type cleaner struct {
	ticker *time.Ticker
	stop   chan struct{}
	once   sync.Once
	wg     sync.WaitGroup
}

func NewCache(max int) *Cache {
	return newCache(max, realClock{})
}

func newCache(max int, clk clock) *Cache {
	cache := &Cache{
		cache:      make(map[string]*list.Element),
		data:       list.New(),
		max:        max,
		defaultTTL: time.Minute * 30,
		clock:      clk,
		cleaner: cleaner{ticker: time.NewTicker(5 * time.Second),
			stop: make(chan struct{}),
		},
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

func (c *Cache) removeExpired() {
	currentTime := c.clock.Now()
	c.mutex.Lock()
	defer c.mutex.Unlock()
	for k, v := range c.cache {
		switch {
		case v.Value.(Data).ttl.IsZero():
		case currentTime.After(v.Value.(Data).ttl):
			delete(c.cache, k)
			c.data.Remove(v)
		}
	}
}

// Close Полностью закрывает кэш как на запись так и на чтение
func (c *Cache) Close() {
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
func (c *Cache) Set(key string, data []byte, ttl time.Duration) {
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
			case val.Value.(Data).ttl.IsZero():
			case currentTime.After(val.Value.(Data).ttl):
				delete(c.cache, val.Value.(Data).key)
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
				delete(c.cache, ptr.Value.(Data).key)
				c.data.Remove(ptr)
			}
		}
	}

	item := Data{
		data: slices.Clone(data),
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
func (c *Cache) Get(key string) ([]byte, bool) {
	if c.closed() {
		return nil, false
	}

	c.mutex.Lock()
	defer c.mutex.Unlock()
	refToItem, exist := c.cache[key]

	if !exist {
		return nil, false
	}

	item := refToItem.Value.(Data)

	if !item.ttl.IsZero() && c.clock.Now().After(item.ttl) {
		delete(c.cache, key)
		c.data.Remove(refToItem)
		return nil, false
	}
	c.data.MoveToFront(refToItem)
	return slices.Clone(item.data), exist
}

// Delete Удаляет элемент кэша
// Если кэш закрыт, то им нельзя пользоваться
func (c *Cache) Delete(key string) {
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
func (c *Cache) Len() int {
	if c.closed() {
		return 0
	}
	c.mutex.Lock()
	defer c.mutex.Unlock()
	return len(c.cache)
}

func (c *Cache) closed() bool {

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
