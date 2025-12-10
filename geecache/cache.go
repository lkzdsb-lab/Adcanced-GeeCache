package geecache

import (
	"geecache/lru"
	"sync"
)

type Cache struct {
	mu         sync.Mutex // 互斥锁
	lru        *lru.Cache
	cacheBytes int64
}

// 并发安全的写入操作
func (c *Cache) add(key string, value ByteView) {
	c.mu.Lock()
	defer c.mu.Unlock()
	// lazy initialization
	if c.lru == nil {
		c.lru = lru.New(c.cacheBytes, nil)
	}
	c.lru.Add(key, value)
}

// 并发安全的写入操作
func (c *Cache) get(key string) (value ByteView, ok bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.lru == nil {
		return
	}
	if v, ok := c.lru.Get(key); ok {
		return v.(ByteView), true
	}

	return
}
