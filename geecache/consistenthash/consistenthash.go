package consistenthash

import (
	"hash/crc32"
	"sort"
	"strconv"
	"sync"
)

// Hash maps bytes to uint32
type Hash func(data []byte) uint32

// Map constains all hashed keys
type Map struct {
	hash     Hash           // 用户自定义hash函数
	replicas int            // 虚拟节点倍数
	keys     []int          // Sorted哈希环
	hashMap  map[int]string // 虚拟节点->真实节点的字典
	mu       sync.RWMutex   // 实现并发安全
}

// New creates a Map instance
func New(replicas int, fn Hash) *Map {
	m := &Map{
		replicas: replicas,
		hash:     fn,
		hashMap:  make(map[int]string),
	}
	if m.hash == nil {
		m.hash = crc32.ChecksumIEEE
	}
	return m
}

// Add adds some keys to the hash.
func (m *Map) Add(keys ...string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, key := range keys {
		for i := 0; i < m.replicas; i++ {
			// 计算每个虚拟节点的hash
			hash := int(m.hash([]byte(strconv.Itoa(i) + key)))
			m.keys = append(m.keys, hash)
			m.hashMap[hash] = key
		}
	}
	// 重新排序
	sort.Ints(m.keys)
}

func (m *Map) Get(key string) string {
	// add read lock
	m.mu.RLock()
	defer m.mu.RUnlock()

	if len(m.keys) == 0 {
		return ""
	}

	hash := int(m.hash([]byte(key)))
	// Binary search for appropriate replica.
	// search函数如果没有找到符合func的下标i，则会返回len(m.keys)
	idx := sort.Search(len(m.keys), func(i int) bool {
		// 往前找到第一个大于key的虚拟节点
		return m.keys[i] >= hash
	})

	// 这里保证能够获取到所有虚拟节点的真实节点
	return m.hashMap[m.keys[idx%len(m.keys)]]
}

// AddNode 支持增加单个节点
func (m *Map) AddNode(key string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for i := 0; i < m.replicas; i++ {
		hash := int(m.hash([]byte(strconv.Itoa(i) + key)))
		m.keys = append(m.keys, hash)
		m.hashMap[hash] = key
	}

	sort.Ints(m.keys)
}

// DelNode 支持删除单个节点
func (m *Map) DelNode(key string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	newKeys := m.keys[:0] // 创建新的环
	for _, v := range m.keys {
		// 从映射表中删除节点
		if m.hashMap[v] == key {
			delete(m.hashMap, v)
			continue
		}
		newKeys = append(newKeys, v)
	}
	// update hash ring
	m.keys = newKeys
	sort.Ints(m.keys)
}
