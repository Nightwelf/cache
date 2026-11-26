package cache

import (
	"slices"
	"testing"
	"time"
)

/*
Скелет:

func TestNewShardedCache_Capacity(t *testing.T) {
        tests := []struct {
                name     string
                capacity int
                shards   int
                want     int // ёмкость одного шарда
        }{
                // твои случаи: 1000/4, 1001/4, 10/16, 0/16
        }
        for _, tt := range tests {
                t.Run(tt.name, func(t *testing.T) {
                        // создать, проверить err через Fatalf, defer Close
                        // сравнить ёмкость шарда с tt.want
                })
        }
}
*/

func TestNewShardedCache_Capacity(t *testing.T) {
	tests := []struct {
		name     string
		capacity int
		shards   int
		want     int // ёмкость одного шарда
	}{
		{
			name:     "Cap 1000 Sha 4",
			capacity: 1000,
			shards:   4,
			want:     250,
		},
		{
			name:     "Cap 1001 Sha 4",
			capacity: 1001,
			shards:   4,
			want:     251,
		},
		{
			name:     "Cap 10 Sha 16",
			capacity: 10,
			shards:   16,
			want:     1,
		},
		{
			name:     "Cap 0 Sha 16",
			capacity: 0,
			shards:   16,
			want:     7,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sh, err := NewShardedCache[int, int](tt.shards, ConfigCache{Capacity: tt.capacity}, nil)

			if err != nil {
				t.Fatalf("NewShardedCache[int, int]() error = %v", err)
			}
			defer sh.Close()
			sCap := sh.shards[0].config.Capacity
			if sCap != tt.want {
				t.Errorf("Shard capacity not valid, got %v, want %v", sCap, tt.want)
			}
		})
	}
}

func TestNewShardedCache_InvalidConfig(t *testing.T) {
	tests := []struct {
		name     string
		capacity int
		shards   int
	}{
		{
			name:     "Sha 0",
			capacity: 16,
			shards:   0,
		},
		{
			name:     "Sha -1",
			capacity: 16,
			shards:   -1,
		},
		{
			name:     "Cap -16",
			capacity: -16,
			shards:   16,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sh, err := NewShardedCache[int, int](tt.shards, ConfigCache{Capacity: tt.capacity}, nil)

			if err == nil {
				if sh != nil {
					defer sh.Close()
				}
				t.Fatalf("NewShardedCache[int, int]() got error %v", err)
			}
		})
	}
}

func BenchmarkShardedCache_Mixed(b *testing.B) {
	itemsCounter := 10000000
	shards := 256
	shardedCache, err := NewShardedCache[string, []byte](shards, ConfigCache{Capacity: itemsCounter}, slices.Clone)

	if err != nil {
		b.Fatalf("NewShardedCache[string, []byte]() error = %v, want nil", err)
	}
	defer shardedCache.Close()

	keys, data := keysData()

	for _, v := range keys {
		shardedCache.Set(v, []byte(v), 5*time.Minute)
	}
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			key := i % len(keys)
			if i%10 == 0 {
				shardedCache.Set(keys[key], data[key], 5*time.Minute)
			} else {
				shardedCache.Get(keys[key])
			}
			i++
		}
	})
}
