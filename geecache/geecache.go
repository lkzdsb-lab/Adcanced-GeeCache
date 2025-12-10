package geecache

import (
	"fmt"
	pb "geecache/geecachepb"
	"geecache/singleflight"
	"log"
	"sync"
)

// A Getter loads data for a key.
type Getter interface {
	Get(key string) ([]byte, error)
}

// A GetterFunc implements Getter with a function.
type GetterFunc func(key string) ([]byte, error)

// Get implements Getter interface function
func (f GetterFunc) Get(key string) ([]byte, error) {
	return f(key)
}

// A Group is a cache namespace and associated data loaded spread over
type Group struct {
	name      string // 唯一名称
	getter    Getter // 回调函数
	mainCache Cache
	peers     PeerPicker // 子节点
	// use singleflight.Group to make sure that
	// each key is only fetched once
	loader *singleflight.Group
}

var (
	mu     sync.RWMutex
	groups = make(map[string]*Group)
)

// NewGroup create a new instance of Group
func NewGroup(name string, cacheBytes int64, getter Getter) *Group {
	if getter == nil {
		panic("nil Getter")
	}
	mu.Lock()
	defer mu.Unlock()
	// peer 的初始化在 RegisterPeers 方法里
	g := &Group{
		name:      name,
		getter:    getter,
		mainCache: Cache{cacheBytes: cacheBytes},
		loader:    &singleflight.Group{},
	}
	groups[name] = g
	return g
}

// GetGroup returns the named group previously created with NewGroup, or
// nil if there's no such group.
func GetGroup(name string) *Group {
	mu.RLock()
	g := groups[name]
	mu.RUnlock()
	return g
}

// Get value for a key from cache
func (g *Group) Get(key string) (ByteView, error) {
	if key == "" {
		return ByteView{}, fmt.Errorf("key is required")
	}
	// 从缓存中拿取数据
	if v, ok := g.mainCache.get(key); ok {
		log.Println("[GeeCache] hit")
		return v, nil
	}
	// 没有则从本地或者远程节点拿
	return g.load(key)
}

// load loads the value for a key from cache or remote
func (g *Group) load(key string) (value ByteView, err error) {
	// 确保了并发场景下针对相同的 key，load 过程只会调用一次
	valueX, err := g.loader.Do(key, func() (interface{}, error) {
		if g.peers != nil { // 判断是否是分布式模式
			if peer, ok := g.peers.PickPeer(key); ok { // 先从远程节点获取值
				if value, err = g.getFromPeer(peer, key); err == nil {
					return value, nil
				}
				log.Println("[GeeCache] Failed to get from peer", err)
			}
		}
		return g.getLocally(key) // 单机模式则在本地获取
	})

	if err != nil {
		return
	}
	return valueX.(ByteView), nil
}

// getLocally loads the original value for a key from the underlying Getter
func (g *Group) getLocally(key string) (ByteView, error) {
	// 使用用户定义的回调函数
	bytes, err := g.getter.Get(key)
	if err != nil {
		return ByteView{}, err

	}
	value := ByteView{b: cloneBytes(bytes)}
	g.populateCache(key, value)
	return value, nil
}

// populateCache adds the value to the cache
func (g *Group) populateCache(key string, value ByteView) {
	g.mainCache.add(key, value)
}

// RegisterPeers registers a PeerPicker for choosing remote peer
func (g *Group) RegisterPeers(peers PeerPicker) {
	if g.peers != nil {
		panic("RegisterPeerPicker called more than once")
	}
	g.peers = peers
}

// getFromPeer loads the value for a key from a remote peer
func (g *Group) getFromPeer(peer PeerGetter, key string) (ByteView, error) {
	req := &pb.Request{
		Group: g.name,
		Key:   key,
	}
	res := &pb.Response{}
	err := peer.Get(req, res)
	if err != nil {
		return ByteView{}, err
	}
	return ByteView{b: res.Value}, nil
}

// AddPeer adds a new peer to the group and broadcasts the change to all peers
func (g *Group) AddPeer(addr string) {
	if httpPool := g.peers.(*HTTPPool); httpPool != nil {
		httpPool.AddPeer(addr)
		httpPool.broadcastChange("add", []string{addr})
	}
}

// RemovePeer removes a peer from the group and broadcasts the change to all peers
func (g *Group) RemovePeer(addr string) {
	if httpPool := g.peers.(*HTTPPool); httpPool != nil {
		httpPool.RemovePeer(addr)
		httpPool.broadcastChange("remove", []string{addr})
	}
}
