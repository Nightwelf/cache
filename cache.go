package cache

import (
	"container/list"
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

const (
	InfinityTTL time.Duration = -1
	UnsetTTL    time.Duration = 0
)

type ConfigCache struct {
	Capacity        int
	DefaultTTL      time.Duration
	CleanerInterval time.Duration
	Clock           Clock
}

type Data[K comparable, V any] struct {
	key  K
	data V
	ttl  time.Time
}

type Cache[K comparable, V any] struct {
	cache   map[K]*list.Element
	data    *list.List
	mutex   sync.Mutex
	cleaner cleaner
	clone   func(object V) V
	config  ConfigCache
	stat    atomicStat
}

type atomicStat struct {
	// попадания
	hits atomic.Int64
	// промахи
	misses atomic.Int64
	// вытеснения
	evictions atomic.Int64
	// истечения
	expirations atomic.Int64
}

func (a *atomicStat) Load() Stat {
	return Stat{
		Hits:        a.hits.Load(),
		Misses:      a.misses.Load(),
		Evictions:   a.evictions.Load(),
		Expirations: a.expirations.Load(),
	}
}

type Stat struct {
	// попадания
	Hits int64
	// промахи
	Misses int64
	// вытеснения
	Evictions int64
	// истечения
	Expirations int64
}

type cleaner struct {
	ticker *time.Ticker
	stop   chan struct{}
	once   sync.Once
	wg     sync.WaitGroup
}

// NewCache при успешном выполнении возвращает кэш, при провале - ошибку
// Передача 0 в конфигах - значения по умолчанию
// Передача отрицательных значений в конфигах - ошибка
// Передача nil в качестве часов - значение по умолчанию
func NewCache[K comparable, V any](config ConfigCache, clone func(object V) V) (*Cache[K, V], error) {
	cl := clone
	if clone == nil {
		cl = func(object V) V {
			return object
		}
	}

	validConfig, err := validateConfig(config)

	if err != nil {
		return nil, err
	}

	cache := &Cache[K, V]{
		cache:  make(map[K]*list.Element),
		data:   list.New(),
		config: validConfig,
		cleaner: cleaner{ticker: time.NewTicker(validConfig.CleanerInterval),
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
	return cache, nil
}

func validateConfig(config ConfigCache) (ConfigCache, error) {

	switch {
	case config.Capacity < 0:
		return ConfigCache{}, errors.New("cache capacity must be positive")
	case config.Capacity == 0:
		config.Capacity = 100
	default:
	}

	switch {
	case config.CleanerInterval < 0:
		return ConfigCache{}, errors.New("cleaner interval must be positive")
	case config.CleanerInterval == 0:
		config.CleanerInterval = time.Minute * 5
	default:
	}

	switch {
	case config.DefaultTTL < 0:
		return ConfigCache{}, errors.New("default ttl must be positive")
	case config.DefaultTTL == 0:
		config.DefaultTTL = time.Minute * 30
	default:
	}

	if config.Clock == nil {
		config.Clock = realClock{}
	}

	return config, nil
}

func (c *Cache[K, V]) Stats() Stat {
	return c.stat.Load()
}
func (c *Cache[K, V]) removeExpired() {
	currentTime := c.config.Clock.Now()
	c.mutex.Lock()
	defer c.mutex.Unlock()
	for k, v := range c.cache {
		switch {
		case v.Value.(Data[K, V]).ttl.IsZero():
		case currentTime.After(v.Value.(Data[K, V]).ttl):
			delete(c.cache, k)
			c.data.Remove(v)
			c.stat.expirations.Add(1)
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

	item := Data[K, V]{
		data: c.clone(data),
		key:  key,
	}

	c.mutex.Lock()
	defer c.mutex.Unlock()
	oldPtr := c.cache[key]
	if oldPtr == nil && c.data.Len() == c.config.Capacity {
		i := 0
		deleted := false
		currentTime := c.config.Clock.Now()
		for _, val := range c.cache {
			if i == 5 {
				break
			}
			switch {
			case val.Value.(Data[K, V]).ttl.IsZero():
			case currentTime.After(val.Value.(Data[K, V]).ttl):
				delete(c.cache, val.Value.(Data[K, V]).key)
				c.data.Remove(val)
				c.stat.expirations.Add(1)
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
				c.stat.evictions.Add(1)
			}
		}
	}

	switch {
	case ttl == InfinityTTL:
	case ttl > UnsetTTL:
		item.ttl = c.config.Clock.Now().Add(ttl)
	default:
		item.ttl = c.config.Clock.Now().Add(c.config.DefaultTTL)
	}

	if oldPtr != nil {
		c.data.Remove(oldPtr)
	}

	ptr := c.data.PushFront(item)
	c.cache[key] = ptr
}

// Get Дает элемент и существует ли он
// Если кэш закрыт, то им нельзя пользоваться
// Время получается до Lock чтобы не блокировать мапу и список пока это не нужно,
// замер на 16 горутинах показал +32% (113 → 150 ns), но придерживаемся принципа: блочим только тогда, когда действительно нужно
func (c *Cache[K, V]) Get(key K) (V, bool) {
	var zero V
	if c.closed() {
		return zero, false
	}

	t := c.config.Clock.Now()

	c.mutex.Lock()
	defer c.mutex.Unlock()
	refToItem, exist := c.cache[key]

	if !exist {
		c.stat.misses.Add(1)
		return zero, false
	}

	item := refToItem.Value.(Data[K, V])

	if !item.ttl.IsZero() && t.After(item.ttl) {
		delete(c.cache, key)
		c.data.Remove(refToItem)
		c.stat.misses.Add(1)
		c.stat.expirations.Add(1)
		return zero, false
	}
	c.data.MoveToFront(refToItem)
	c.stat.hits.Add(1)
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

type Clock interface {
	Now() time.Time
}

type realClock struct{}

func (realClock) Now() time.Time { return time.Now() }
