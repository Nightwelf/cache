package cache

import (
	"sync"
	"testing"
	"time"
)

func TestCache_StatsConcurrent(t *testing.T) {
	cache, err := NewCache[int, int](ConfigCache{Capacity: 200}, nil)

	if err != nil {
		t.Fatalf("NewCache[int, int() error = %v, want nil", err)
	}
	defer cache.Close()

	for i := range 100 {
		cache.Set(i, i, 5*time.Minute)
	}

	const goroutines = 16
	const getsPerGoroutine = 1000
	var wg sync.WaitGroup
	for range goroutines {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range getsPerGoroutine {
				cache.Get(i % 200)
			}
		}()
	}
	wg.Wait()

	stat := cache.Stats()
	if stat.Hits+stat.Misses != goroutines*getsPerGoroutine {
		t.Errorf("stat.Hits: %v, stat.Misses: %v, stat.Hits + stat.Misses: %v, goroutines*getsPerGoroutine: %v", stat.Hits, stat.Misses, stat.Hits+stat.Misses, goroutines*getsPerGoroutine)
	}
}
