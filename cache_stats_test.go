package cache

import (
	"sync"
	"testing"
	"time"
)

func TestCache_StatsConcurrent(t *testing.T) {
	conf := ConfigCache{Capacity: 200}
	fakeC := fakeClock{fake: time.Now()}
	conf.Clock = &fakeC
	cache, err := NewCache[int, int](conf, nil)

	if err != nil {
		t.Fatalf("NewCache[int, int() error = %v, want nil", err)
	}
	defer cache.Close()

	for i := range 100 {
		if i%2 > 0 {
			cache.Set(i, i, 1*time.Minute)
		} else {
			cache.Set(i, i, 5*time.Minute)
		}
	}
	fakeC.Advance(2 * time.Minute)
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
		t.Errorf("Hits: %v, Misses: %v, Hits + Misses: %v, goroutines*getsPerGoroutine: %v", stat.Hits, stat.Misses, stat.Hits+stat.Misses, goroutines*getsPerGoroutine)
	}
	if stat.Expirations != 50 {
		t.Errorf("Expirations = %v, want 50", stat.Expirations)
	}
}
