**Кэш**

## Описание
Пакет представляет собой in-memory cache с возможностью шардирования. Разработан old-school style без AI в рамках самостоятельного обучения GO. Это моя первая разработка на GO.

## Как пользоваться
Один инстанс кэша

``` go
package main

import (
	"fmt"
	"slices"

	"github.com/nightwelf/cache"
)

func main() {
	// Новый кэш
	c, err := cache.NewCache[string, []byte](cache.ConfigCache{}, slices.Clone)

	if err != nil {
		fmt.Println(err)
		return
	}
	defer c.Close()

	// Установить значение в кэш
	c.Set("hello", []byte("world"), cache.UnsetTTL)

	// Получить значение из кэша
	val, exist := c.Get("hello")
	if !exist {
		fmt.Println("Value key 'hello' not exist")
		return
	}

	_, exist2 := c.Get("hello2")
	if exist2 {
		fmt.Println("Value key 'hello2' exist")
		return
	}

	fmt.Println("hello", string(val))
	fmt.Println("hello2", exist2)
}
```

Шардированный кэш

``` go
package main

import (
	"fmt"
	"slices"

	"github.com/nightwelf/cache"
)

func main() {
	// Новый шардированный кэш
	cs, errSharded := cache.NewShardedCache[string, []byte](5, cache.ConfigCache{}, slices.Clone)

	if errSharded != nil {
		fmt.Println(errSharded)
		return
	}

	defer cs.Close()

	// Установить значение в кэш
	cs.Set("hello", []byte("world"), cache.UnsetTTL)

	// Получить значение из кэша
	val, exist := cs.Get("hello")
	if !exist {
		fmt.Println("Value key 'hello' not exist")
		return
	}

	_, exist2 := cs.Get("hello2")
	if exist2 {
		fmt.Println("Value key 'hello2' exist")
		return
	}

	fmt.Println("hello", string(val))
	fmt.Println("hello2", exist2)
}
```

## Устройство


## цифры накладных расходов статистики (1-4%)
## ограничения и что не сделано

## Бенчмарк

Что меряли: смешанная нагрузка 90% Get / 10% Set, 1000 ключей,
`BenchmarkCache_Mixed` и `BenchmarkShardedCache_Mixed`, go1.27.1, i7-11700K (8 ядер / 16 потоков).

| потоков | обычный  | 16 шардов | 256 шардов |
|---------|----------|-----------|------------|
| 1       | 90.9 ns  | 100.0 ns  |114.8ns|
| 4       | 104.5 ns | 74.6 ns   |47.92ns|
| 8       | 121.4 ns | 62.4 ns   |30.07ns|
| 16      | 148.8 ns | 54.4 ns   |25.43ns|


## Почему так

1 поток: 16 шардов медленнее, тк есть подсчет хэша, 256 медленнее 16, тк структур в 16 раз больше и они не влезают в кэш L1/L2 процессора -> больше промахов (в теории)

4-16 потоков: шардирование дает прирост, тк есть несколько независимых инстансов кэша, у обычного кэша один мьютекс (замок) на всех, а при шардировании у каждого шарда свой 

почему не линейно: 8 физических ядер, парадокс дней рождения, общие строки памяти

профиль блокировок: ожидание 6,57 с → 0,76 с (16) → 0,29 с (256) на 5 млн операций

## Ограничения шардирования

LRU по шарду, а не глобальный, поэтому могут быть выкинуты валидные записи

Емкость округляется вверх: если передать в емкость 10, а шардов 16, то емкость будет 16

На каждый шард поднимается своя горутина-уборщик со своим тикером