package singleflight

import "sync"

// 代表正在进行中，或已经结束的请求
type call struct {
	wg  sync.WaitGroup
	val interface{}
	err error
}

// Group singleflight 的主数据结构，管理不同 key 的请求(call)
type Group struct {
	mu sync.Mutex       // protects m
	m  map[string]*call // key -> call
}

// Do 针对相同的 key，无论 Do 被调用多少次，函数 fn 都只会被调用一次
func (g *Group) Do(key string, fn func() (interface{}, error)) (interface{}, error) {
	g.mu.Lock() // 对访问map操作加锁
	// 初始化map映射
	if g.m == nil {
		g.m = make(map[string]*call)
	}
	// 如果该call正在进行或已经结束， 直接取而不是发送新的请求
	if c, ok := g.m[key]; ok {
		g.mu.Unlock()
		c.wg.Wait() // 等待正在被处理的相同的call结束
		return c.val, c.err
	}
	// 如果该请求并未被记录，则新建一个请求
	c := new(call)
	c.wg.Add(1) // 发请求前加锁
	g.m[key] = c
	g.mu.Unlock() // 待成功添加后释放

	c.val, c.err = fn()
	c.wg.Done()

	g.mu.Lock()
	delete(g.m, key)
	g.mu.Unlock() // call结束调用的善后操作

	return c.val, c.err
}
