package cache

import (
	"bytes"
	"math/rand/v2"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"
)

var config = ConfigCache{
	Capacity:        100,
	DefaultTTL:      30 * time.Minute,
	CleanerInterval: 5 * time.Minute,
	Clock:           realClock{},
}

func TestCache_Get(t *testing.T) {
	testData := []struct {
		name   string
		data   []byte
		wantOK bool
	}{
		{name: "c1", data: []byte("ccc1"), wantOK: true},
		{name: "c2", data: []byte("ccc2"), wantOK: true},
		{name: "c3", data: []byte("ccc3"), wantOK: true},
		{name: "c4", data: []byte("ccc4"), wantOK: true},
		{name: "c5", data: []byte("ccc5"), wantOK: true},
		{name: "zzz", data: nil, wantOK: false},
	}

	cache, err := NewCache[string, []byte](config, slices.Clone)
	if err != nil {
		t.Fatalf("NewCache[string, []byte]: %v", err)
	}
	defer cache.Close()

	for _, item := range testData {
		if item.wantOK && item.data != nil {
			cache.Set(item.name, item.data, 30*time.Second)
		}
	}

	for _, val := range testData {
		t.Run(val.name, func(t *testing.T) {
			if got, ok := cache.Get(val.name); !bytes.Equal(got, val.data) || ok != val.wantOK {
				t.Errorf("Get(%s) = %q, want %q", val.name, got, val.data)
			}
		})
	}
}

func TestCache_Set(t *testing.T) {
	testData := []struct {
		name   string
		data   []byte
		wantOK bool
	}{
		{name: "c1", data: []byte("ccc1"), wantOK: true},
		{name: "c2", data: []byte("ccc2"), wantOK: true},
		{name: "c3", data: []byte("ccc3"), wantOK: true},
		{name: "c4", data: []byte("ccc4"), wantOK: true},
	}

	cache, err := NewCache[string, []byte](config, slices.Clone)
	if err != nil {
		t.Fatalf("NewCache[string, []byte]: %v", err)
	}
	defer cache.Close()

	for _, val := range testData {
		t.Run("проверка установка Set", func(t *testing.T) {
			if val.wantOK {
				cache.Set(val.name, val.data, 30*time.Second)
				if got, ok := cache.Get(val.name); !bytes.Equal(got, val.data) || ok != val.wantOK {
					t.Errorf("Set(%s) = %q, want %q", val.name, got, val.data)
				}
			}
		})
	}

	newVal := "123"
	currentLen := cache.Len()
	for _, item := range testData {
		cache.Set(item.name, []byte(newVal), 30*time.Second)
	}

	for _, val := range testData {
		t.Run("проверка перезапись Set", func(t *testing.T) {
			if val.wantOK {
				if got, ok := cache.Get(val.name); !bytes.Equal(got, []byte(newVal)) || ok != val.wantOK || cache.Len() != currentLen {
					t.Errorf("Set(%s) = %q, want %q", val.name, got, newVal)
				}
			}
		})
	}
}

func TestCache_Delete(t *testing.T) {
	dKey := "dKey"
	c := config
	c.Capacity = 3
	cache, err := NewCache[string, []byte](c, slices.Clone)
	if err != nil {
		t.Fatalf("NewCache[string, []byte]: %v", err)
	}
	defer cache.Close()

	cache.Set(dKey, []byte("asdfasdf"), 30*time.Second)

	t.Run("проверка Delete ключ есть", func(t *testing.T) {
		lenBefore := cache.Len()
		cache.Delete(dKey)
		lenAfter := cache.Len()
		_, exist := cache.Get(dKey)
		if lenAfter == lenBefore || exist {
			t.Errorf("Delete error")
		}
	})
	t.Run("проверка Delete ключа нет", func(t *testing.T) {
		nokey := dKey + dKey + dKey
		lenBefore := cache.Len()
		cache.Delete(nokey)
		lenAfter := cache.Len()
		if lenAfter != lenBefore {
			t.Errorf("Delete error")
		}
	})

}

func TestCache_Len(t *testing.T) {
	t.Run("проверка Len", func(t *testing.T) {
		cache, err := NewCache[string, []byte](config, slices.Clone)
		if err != nil {
			t.Fatalf("NewCache[string, []byte]: %v", err)
		}
		defer cache.Close()
		cl := cache.Len()
		if cl != 0 {
			t.Errorf("Len() = %d, want 0", cl)
		}
	})
}

func TestCache_Mutation(t *testing.T) {
	t.Run("проверка Mutation", func(t *testing.T) {
		cache, err := NewCache[string, []byte](config, slices.Clone)
		if err != nil {
			t.Fatalf("NewCache[string, []byte]: %v", err)
		}
		defer cache.Close()
		buf := []byte("hello")
		cache.Set("k", buf, 30*time.Second)
		buf[0] = 'J'
		current, _ := cache.Get("k")

		if bytes.Equal(current, buf) {
			t.Errorf("Values equal. Cache value = %d, buf value = %d", current, buf)
		}

	})

	t.Run("проверка Mutation", func(t *testing.T) {
		cache, err := NewCache[string, []byte](config, slices.Clone)
		if err != nil {
			t.Fatalf("NewCache[string, []byte]: %v", err)
		}
		defer cache.Close()
		cache.Set("k", []byte("hello"), 30*time.Second)
		current, _ := cache.Get("k")
		current[0] = 's'

		newCurrent, _ := cache.Get("k")

		if current[0] == newCurrent[0] {
			t.Errorf("Values equal. Cache value = %d, buf value = %d", current[0], newCurrent[0])
		}
	})
}
func TestCache_Concurrent(t *testing.T) {
	count := 2000
	t.Run("Race", func(t *testing.T) {
		cache, err := NewCache[string, []byte](config, slices.Clone)
		if err != nil {
			t.Fatalf("NewCache[string, []byte]: %v", err)
		}
		defer cache.Close()
		wg := sync.WaitGroup{}
		wg.Add(count)
		for index := range count {
			go func() {
				defer wg.Done()
				s := strconv.Itoa(index)
				cache.Set("k"+s, []byte("hello"+s), 30*time.Second)
				cache.Get("k" + s)
			}()
		}
		wg.Wait()
	})
}

func TestCache_TTL(t *testing.T) {
	testData := []struct {
		name                 string
		initTTL              time.Duration
		checkFirstTTL        time.Duration
		checkSecondTTL       time.Duration
		checkSecondMustExist bool
	}{
		{
			name:                 "TTL 5с",
			initTTL:              5 * time.Second,
			checkFirstTTL:        4 * time.Second,
			checkSecondTTL:       6 * time.Second,
			checkSecondMustExist: false,
		},
		{
			name:                 "InfinityTTL",
			initTTL:              InfinityTTL,
			checkFirstTTL:        60 * time.Minute,
			checkSecondTTL:       600000 * time.Minute,
			checkSecondMustExist: true,
		},
		{
			name:                 "UnsetTTL",
			initTTL:              UnsetTTL,
			checkFirstTTL:        29 * time.Minute,
			checkSecondTTL:       31 * time.Minute,
			checkSecondMustExist: false,
		},
	}

	for _, value := range testData {
		t.Run(value.name, func(t *testing.T) {
			conf := config
			fakeC := fakeClock{fake: time.Now()}
			conf.Clock = &fakeC
			cache, err := NewCache[string, []byte](conf, slices.Clone)
			if err != nil {
				t.Fatalf("NewCache[string, []byte]: %v", err)
			}
			defer cache.Close()
			cache.Set("k", []byte("hello"), value.initTTL)
			fakeC.Advance(value.checkFirstTTL)
			val, exist := cache.Get("k")
			if !exist {
				t.Errorf("First ttl check. Val '%s' is exist: %v, want %v", val, exist, value.checkSecondMustExist)
			}
			fakeC.Advance(value.checkSecondTTL - value.checkFirstTTL)
			val, exist = cache.Get("k")
			if exist != value.checkSecondMustExist {
				t.Errorf("Second ttl check. Val '%s' is exist: %v, want %v", val, exist, value.checkSecondMustExist)
			}
		})
	}
}

type fakeClock struct {
	fake time.Time
	mu   sync.Mutex
}

func (f *fakeClock) Advance(d time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.fake = f.fake.Add(d)
}

func (f *fakeClock) Now() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.fake
}

func TestCache_Close(t *testing.T) {
	t.Run("Close", func(t *testing.T) {
		cache, err := NewCache[string, []byte](config, slices.Clone)
		if err != nil {
			t.Fatalf("NewCache[string, []byte]: %v", err)
		}
		ch := make(chan struct{})
		go func() {
			cache.Close()
			close(ch)
		}()
		ticker := time.NewTicker(1 * time.Second)
		select {
		case <-ticker.C:
			t.Errorf("Close cache timeout")
		case <-ch:
			t.Log("Cache closed")
		}
		ticker.Stop()
	})
}

func TestCache_Cleaner(t *testing.T) {
	conf := config
	fakeC := fakeClock{fake: time.Now()}
	conf.Clock = &fakeC
	cache, err := NewCache[string, []byte](conf, slices.Clone)
	if err != nil {
		t.Fatalf("NewCache[string, []byte]: %v", err)
	}
	defer cache.Close()
	t.Run("Cleaner", func(t *testing.T) {
		cache.Set("k1", []byte("hello"), 5*time.Second)
		cache.Set("k2", []byte("hello"), InfinityTTL)

		fakeC.Advance(6 * time.Second)
		cache.removeExpired()
		l := cache.Len()
		if l != 1 {
			t.Errorf("Cache len is not valid. Len %v, wait 1", l)
		}
	})
}

func TestCache_PorVit(t *testing.T) {
	conf := config
	fakeC := fakeClock{fake: time.Now()}
	conf.Clock = &fakeC
	conf.Capacity = 3
	cache, err := NewCache[string, []byte](conf, slices.Clone)
	if err != nil {
		t.Fatalf("NewCache[string, []byte]: %v", err)
	}
	defer cache.Close()
	t.Run("Порядок вытеснения", func(t *testing.T) {
		cache.Set("a", []byte("Ahello"), 5*time.Second)
		cache.Set("b", []byte("Bhello"), 5*time.Second)
		cache.Set("c", []byte("Chello"), 5*time.Second)

		cache.Get("a")

		cache.Set("d", []byte("Dhello"), 5*time.Second)

		_, exist := cache.Get("b")

		if exist {
			t.Errorf("Cache contains b, but must not contains")
		}

		cl := cache.Len()
		if cl != 3 {
			t.Errorf("Cache len = %v, but want 3", cl)
		}

		_, aOK := cache.Get("a")
		_, cOK := cache.Get("c")
		_, dOK := cache.Get("d")
		if !aOK || !cOK || !dOK {
			t.Errorf("Cache contains a = %v, c = %v, d = %v", aOK, cOK, dOK)
		}

	})
}

func TestCache_Invariant(t *testing.T) {
	conf := config
	fakeC := fakeClock{fake: time.Now()}
	conf.Clock = &fakeC
	conf.Capacity = 3
	cache, err := NewCache[string, []byte](conf, slices.Clone)
	if err != nil {
		t.Fatalf("NewCache[string, []byte]: %v", err)
	}
	defer cache.Close()

	ttt := 5 * time.Second

	t.Run("Порядок вытеснения", func(t *testing.T) {
		for index := range 1000 {
			switch rand.IntN(3) {
			case 0:
				cache.Set(strconv.Itoa(index%9), []byte("hello"+strconv.Itoa(index)), ttt)
				checkInvariant(t, cache)
			case 1:
				cache.Get(strconv.Itoa(index % 9))
				checkInvariant(t, cache)
			case 2:
				cache.Delete(strconv.Itoa(index % 9))
				checkInvariant(t, cache)
			}
		}
	})
}

func checkInvariant[K comparable, V any](t *testing.T, c *Cache[K, V]) {
	t.Helper()
	if len(c.cache) != c.data.Len() {
		t.Fatalf("Cache len = %d, want %d", len(c.cache), c.data.Len())
	}
	for e := c.data.Front(); e != nil; e = e.Next() {
		if c.cache[e.Value.(dataItem[K, V]).key] != e {
			t.Fatalf("Не выполнено условие:мапа по ключу этого узла указывает именно на этот узел %v  %v", c.cache[e.Value.(dataItem[K, V]).key], e)
		}
	}
}

func TestCache_Set2(t *testing.T) {
	conf := config
	fakeC := fakeClock{fake: time.Now()}
	conf.Clock = &fakeC
	conf.Capacity = 3
	cache, err := NewCache[string, []byte](conf, slices.Clone)
	if err != nil {
		t.Fatalf("NewCache[string, []byte]: %v", err)
	}
	defer cache.Close()
	t.Run("TestCache_Set2", func(t *testing.T) {
		cache.Set("a", []byte("Ahello"), 300*time.Minute)
		cache.Set("b", []byte("Bhello"), 5*time.Second)
		cache.Set("c", []byte("Chello"), InfinityTTL)

		fakeC.Advance(200 * time.Minute)

		cache.Set("d", []byte("Dhello"), 5*time.Second)

		cl := cache.Len()
		if cl != 3 {
			t.Errorf("Cache len = %v, but want 3", cl)
		}

		_, aOK := cache.Get("a")
		_, cOK := cache.Get("c")
		_, dOK := cache.Get("d")
		if !aOK || !cOK || !dOK {
			t.Errorf("Cache contains a = %v, c = %v, d = %v", aOK, cOK, dOK)
		}

	})
}

func TestCache_OtherTypes(t *testing.T) {
	type MySomeData struct {
		d string
	}

	type MySomeKey struct {
		k int
	}

	cache, err := NewCache[MySomeKey, MySomeData](config, nil)
	if err != nil {
		t.Fatalf("NewCache[string, []byte]: %v", err)
	}
	defer cache.Close()

	dKey := MySomeKey{
		k: 1,
	}
	dData := MySomeData{
		d: "ok",
	}

	cache.Set(dKey, dData, 30*time.Second)

	t.Run("Get существующего ключа отдаёт структуру", func(t *testing.T) {
		data, exist := cache.Get(dKey)
		if data.d != dData.d || !exist {
			t.Errorf("Get error got data %v, want data %v, got exist %v, want exist %v", data, dData, exist, true)
		}
	})
	t.Run("Get отсутствующего отдаёт zero value и false", func(t *testing.T) {
		nokey := MySomeKey{
			k: 123,
		}

		data, exist := cache.Get(nokey)
		if exist {
			t.Errorf("Get error got exist %v, want exist %v", exist, false)
		}

		var zero MySomeData
		if data != zero {
			t.Errorf("Get error got data %v, want data %v", data, zero)
		}
	})

}

func TestCache_Config(t *testing.T) {
	t.Run("Default config", func(t *testing.T) {
		defaultConfig := ConfigCache{}
		cache, err := NewCache[int, int](defaultConfig, nil)
		if err != nil {
			t.Fatalf("NewCache[int, int]() error = %v, want nil", err)
		}
		defer cache.Close()

		switch {
		case cache.config.Capacity != 100:
			t.Fatalf("Capacity %v, want 100", cache.config.Capacity)
		case cache.config.CleanerInterval != time.Minute*5:
			t.Fatalf("CleanerInterval %v, want %v", cache.config.CleanerInterval, time.Minute*5)
		case cache.config.DefaultTTL != time.Minute*30:
			t.Fatalf("DefaultTTL %v, want %v", cache.config.DefaultTTL, time.Minute*30)
		default:
		}
	})
	t.Run("Capacity is -1", func(t *testing.T) {
		invalidConfig := config
		invalidConfig.Capacity = -1
		cache, err := NewCache[int, int](invalidConfig, nil)
		if err == nil {
			t.Fatalf("NewCache[int, int]() error = %v, want error", err)
		}
		if cache != nil {
			cache.Close()
		}
	})
	t.Run("DefaultTTL is -1", func(t *testing.T) {
		invalidConfig := config
		invalidConfig.DefaultTTL = -1
		cache, err := NewCache[int, int](invalidConfig, nil)
		if err == nil {
			t.Fatalf("NewCache[int, int]() error = %v, want error", err)
		}

		if cache != nil {
			cache.Close()
		}
	})
	t.Run("CleanerInterval is -1", func(t *testing.T) {
		invalidConfig := config
		invalidConfig.CleanerInterval = -1
		cache, err := NewCache[int, int](invalidConfig, nil)
		if err == nil {
			t.Fatalf("NewCache[int, int]() error = %v, want error", err)
		}

		if cache != nil {
			cache.Close()
		}
	})
}

func BenchmarkCache_Get(b *testing.B) {

	itemsCounter := 10000000
	cache, err := NewCache[int, int](ConfigCache{Capacity: itemsCounter}, nil)

	if err != nil {
		b.Fatalf("NewCache[int, int]() error = %v, want nil", err)
	}
	defer cache.Close()
	cache.Set(1, 1, 5*time.Minute)
	for b.Loop() {
		cache.Get(1)
	}
}
func BenchmarkCache_GetBytes(b *testing.B) {

	itemsCounter := 10000000
	cache, err := NewCache[string, []byte](ConfigCache{Capacity: itemsCounter}, slices.Clone)

	if err != nil {
		b.Fatalf("NewCache[int, int]() error = %v, want nil", err)
	}
	defer cache.Close()
	cache.Set("hi", []byte("hello"), 5*time.Minute)
	for b.Loop() {
		cache.Get("hi")
	}
}

func BenchmarkCache_GetParallel(b *testing.B) {

	itemsCounter := 10000000
	cache, err := NewCache[string, []byte](ConfigCache{Capacity: itemsCounter}, slices.Clone)

	if err != nil {
		b.Fatalf("NewCache[string, []byte]() error = %v, want nil", err)
	}
	defer cache.Close()
	cache.Set("hi", []byte("hello"), 5*time.Minute)
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			cache.Get("hi")
		}
	})
}

func BenchmarkCache_Set(b *testing.B) {
	itemsCounter := 10000000
	cache, err := NewCache[string, []byte](ConfigCache{Capacity: itemsCounter}, slices.Clone)

	if err != nil {
		b.Fatalf("NewCache[string, []byte]() error = %v, want nil", err)
	}
	defer cache.Close()

	keys, data := keysData()

	i := 0
	b.ResetTimer()
	for b.Loop() {
		key := i % len(keys)
		cache.Set(keys[key], data[key], 5*time.Minute)
		i++
	}
}

func keysData() ([]string, [][]byte) {
	var keys []string
	var data [][]byte
	for i := range 1000 {
		key := strconv.Itoa(i)
		keys = append(keys, key)
		data = append(data, []byte(key))
	}

	return keys, data
}

func BenchmarkCache_Mixed(b *testing.B) {
	itemsCounter := 10000000
	cache, err := NewCache[string, []byte](ConfigCache{Capacity: itemsCounter}, slices.Clone)

	if err != nil {
		b.Fatalf("NewCache[string, []byte]() error = %v, want nil", err)
	}
	defer cache.Close()

	keys, data := keysData()

	for _, v := range keys {
		cache.Set(v, []byte(v), 5*time.Minute)
	}
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			key := i % len(keys)
			if i%10 == 0 {
				cache.Set(keys[key], data[key], 5*time.Minute)
			} else {
				cache.Get(keys[key])
			}
			i++
		}
	})
}
