package cache

import (
	"fmt"
	"slices"
)

func ExampleNewCache() {
	// Новый кэш
	cache, err := NewCache[string, []byte](ConfigCache{}, slices.Clone)

	if err != nil {
		fmt.Println(err)
		return
	}
	defer cache.Close()

	// Установить значение в кэш
	cache.Set("hello", []byte("world"), UnsetTTL)

	// Получить значение из кэша
	val, exist := cache.Get("hello")
	if !exist {
		fmt.Println("Value key 'hello' not exist")
		return
	}

	_, exist2 := cache.Get("hello2")
	if exist2 {
		fmt.Println("Value key 'hello2' exist")
		return
	}

	fmt.Println("hello", string(val))
	fmt.Println("hello2", exist2)
	// Output:
	// hello world
	// hello2 false
}

func ExampleNewShardedCache() {
	// Новый шардированный кэш
	cacheSharded, errSharded := NewShardedCache[string, []byte](5, ConfigCache{}, slices.Clone)

	if errSharded != nil {
		fmt.Println(errSharded)
		return
	}

	defer cacheSharded.Close()

	// Установить значение в кэш
	cacheSharded.Set("hello", []byte("world"), UnsetTTL)

	// Получить значение из кэша
	val, exist := cacheSharded.Get("hello")
	if !exist {
		fmt.Println("Value key 'hello' not exist")
		return
	}

	_, exist2 := cacheSharded.Get("hello2")
	if exist2 {
		fmt.Println("Value key 'hello2' exist")
		return
	}

	fmt.Println("hello", string(val))
	fmt.Println("hello2", exist2)
	// Output:
	// hello world
	// hello2 false
}
