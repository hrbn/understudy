package classify

import (
	"container/list"
	"sync"

	"github.com/zeebo/xxh3"
)

// sqlHash is a 128-bit hash of SQL text, the parse cache's key.
type sqlHash = xxh3.Uint128

func hashSQL(sql string, isNonStandardStrings bool) sqlHash {
	hash := xxh3.HashString128(sql)
	if isNonStandardStrings {
		// standard_conforming_strings = off parses backslashes differently,
		// so the same text can mean another statement.
		hash.Lo ^= 1
	}
	return hash
}

// ruleKey is the rule cache's key: the checks it caches depend only on the
// SQL, the resolved search_path, the user and the catalog snapshot.
type ruleKey struct {
	sql        sqlHash
	searchPath string
	user       string
	snapshotID uint64
}

// lru is a fixed-size least-recently-used cache, safe for concurrent use.
type lru[K comparable, V any] struct {
	capacity int

	mutex   sync.Mutex
	order   *list.List
	entries map[K]*list.Element
}

type lruEntry[K comparable, V any] struct {
	key   K
	value V
}

func newLRU[K comparable, V any](capacity int) *lru[K, V] {
	if capacity < 1 {
		capacity = 1
	}
	return &lru[K, V]{capacity: capacity, order: list.New(), entries: map[K]*list.Element{}}
}

func (c *lru[K, V]) lookup(key K) (V, bool) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	element, found := c.entries[key]
	if !found {
		var zero V
		return zero, false
	}
	c.order.MoveToFront(element)
	return element.Value.(*lruEntry[K, V]).value, true
}

func (c *lru[K, V]) store(key K, value V) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	if element, found := c.entries[key]; found {
		element.Value.(*lruEntry[K, V]).value = value
		c.order.MoveToFront(element)
		return
	}
	c.entries[key] = c.order.PushFront(&lruEntry[K, V]{key: key, value: value})
	for c.order.Len() > c.capacity {
		oldest := c.order.Back()
		c.order.Remove(oldest)
		delete(c.entries, oldest.Value.(*lruEntry[K, V]).key)
	}
}

func (c *lru[K, V]) size() int {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	return c.order.Len()
}
