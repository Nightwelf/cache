package cache

import (
	"fmt"
	"slices"
)

func ExampleNewCache() {
	cache, err := NewCache[string, []byte](ConfigCache{}, slices.Clone)

	if err != nil {
		fmt.Println(err)
		return
	}
	defer cache.Close()
	cache.Set("hello", []byte("world"), UnsetTTL)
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
