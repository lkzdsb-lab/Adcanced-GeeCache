package geecache

import (
	"bytes"
	"fmt"
	"geecache/consistenthash"
	pb "geecache/geecachepb"
	"io"
	"log"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"
)

const (
	defaultBasePath = "/_geecache/"
	defaultReplicas = 50
)

// HTTPPool implements PeerPicker for a pool of HTTP peers.
type HTTPPool struct {
	// this peer's base URL, e.g. "https://example.net:8000"
	self        string // name
	basePath    string
	mu          sync.RWMutex           // protects peers
	peers       *consistenthash.Map    // 根据具体的key选择节点
	httpGetters map[string]*httpGetter // 映射远程节点和httpGetter keyed by e.g. "http://10.0.0.2:8008"
	failed      map[string]int         // 记录心跳包的连续失败次数
}

// httpGetter implements PeerGetter for HTTP peers.
type httpGetter struct {
	baseURL string // 表示将要访问的远程节点的地址
}

// NewHTTPPool initializes an HTTP pool of peers.
func NewHTTPPool(self string) *HTTPPool {
	return &HTTPPool{
		self:        self,
		basePath:    defaultBasePath,
		failed:      make(map[string]int),
		httpGetters: make(map[string]*httpGetter),
	}
}

// Log info with server name
func (p *HTTPPool) Log(format string, v ...interface{}) {
	log.Printf("[Server %s] %s", p.self, fmt.Sprintf(format, v...))
}

// ServeHTTP handle all http requests
func (p *HTTPPool) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// 判断该URL是否合法
	// 处理对peers操作的请求
	if strings.HasPrefix(r.URL.Path, p.basePath+"peers") {
		p.handlePeersControl(w, r)
		return
	}

	// 处理心跳包相关请求
	if strings.HasPrefix(r.URL.Path, p.basePath+"ping") {
		w.WriteHeader(200)
		w.Write([]byte("ok"))
	}
	// 处理cache相关的请求
	if !strings.HasPrefix(r.URL.Path, p.basePath) {
		panic("HTTPPool serving unexpected path: " + r.URL.Path)
	}
	p.Log("%s %s", r.Method, r.URL.Path)
	// /<basepath>/<groupname>/<key> required
	parts := strings.SplitN(r.URL.Path[len(p.basePath):], "/", 2)
	if len(parts) != 2 {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}

	groupName := parts[0]
	key := parts[1]

	// 获取Group继续处理
	group := GetGroup(groupName)
	if group == nil {
		http.Error(w, "no such group: "+groupName, http.StatusNotFound)
		return
	}

	view, err := group.Get(key)
	body, err := proto.Marshal(&pb.Response{Value: view.ByteSlice()})
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/octet-stream")
	w.Write(body)
}

// Get 向其他节点发送 HTTP 请求获取缓存值
func (h *httpGetter) Get(in *pb.Request, out *pb.Response) error {
	// 拼接URL
	u := fmt.Sprintf(
		"%v%v/%v",
		h.baseURL,
		url.QueryEscape(in.GetGroup()),
		url.QueryEscape(in.GetKey()),
	)
	res, err := http.Get(u)
	if err != nil {
		return err
	}
	defer func(Body io.ReadCloser) {
		err := Body.Close()
		if err != nil {
			log.Fatal(err)
		}
	}(res.Body)

	// 一些错误处理
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("server returned: %v", res.Status)
	}

	bytes, err := io.ReadAll(res.Body)
	if err != nil {
		return fmt.Errorf("reading response body: %v", err)
	}

	if err = proto.Unmarshal(bytes, out); err != nil {
		return fmt.Errorf("decoding response body: %v", err)
	}

	return nil
}

func (p *HTTPPool) Set(peers ...string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	// 创建hash环
	p.peers = consistenthash.New(defaultReplicas, nil)
	// 将真实节点映射的虚拟节点添加到Map上
	p.peers.Add(peers...)
	p.httpGetters = make(map[string]*httpGetter)
	for _, peer := range peers {
		p.httpGetters[peer] = &httpGetter{baseURL: peer + p.basePath}
	}
}

// PickPeer picks a peer according to key
func (p *HTTPPool) PickPeer(key string) (PeerGetter, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if peer := p.peers.Get(key); peer != "" && peer != p.self {
		p.Log("Pick peer %s", peer)
		return p.httpGetters[peer], true
	}
	return nil, false
}

func (p *HTTPPool) AddPeer(peer string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.self == peer {
		return // 如果添加的节点是自己，则直接返回
	}
	if _, ok := p.httpGetters[peer]; ok {
		return
	}
	p.peers.AddNode(peer) // 添加单个节点
	p.httpGetters[peer] = &httpGetter{baseURL: peer + p.basePath}
}

// RemovePeer 删除节点
func (p *HTTPPool) RemovePeer(peer string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.self == peer {
		p.Log("Can not remove itself")
		return
	}
	p.peers.DelNode(peer)
	delete(p.httpGetters, peer)
}

// peerListLocked 提取所有的地址，保护互斥锁的前提下获取最新的节点列表，返回string
func (p *HTTPPool) peerListLocked() []string {
	node := make([]string, len(p.httpGetters))
	for k := range p.httpGetters {
		node = append(node, k)
	}
	return node
}

func (p *HTTPPool) handlePeersControl(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		p.mu.RLock()
		val := p.peerListLocked() // get the newest peers
		p.mu.RUnlock()
		body, err := proto.Marshal(&pb.PeerList{Peers: val})
		if err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Write(body)
		return
	case http.MethodPost:
		// accept JSON with action
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		var payload pb.PeersPayload
		if err := proto.Unmarshal(body, &payload); err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		// avoid broadcasting back to origin
		if payload.Source == p.self {
			w.WriteHeader(200)
			return
		}
		switch payload.Action {
		case "add":
			for _, peer := range payload.Peers {
				p.AddPeer(peer)
			}
		case "remove":
			for _, peer := range payload.Peers {
				p.RemovePeer(peer)
			}
		case "set":
			p.Set(payload.Peers...)
		default:
			http.Error(w, "unknown action", 400)
			return
		}
		w.WriteHeader(200)
		return
	default:
		http.Error(w, "method not allowed", 405)
		return
	}
}

// 广播新的节点，是其他节点同步
func (p *HTTPPool) broadcastChange(action string, peers []string) {
	p.mu.RLock()
	// 安全获取需要广播的节点
	targets := p.peerListLocked()
	p.mu.RUnlock()

	payload := pb.PeersPayload{Action: action, Peers: peers}
	// 生成protobuf数据类型
	data, _ := proto.Marshal(&payload)
	if data == nil {
		return
	}
	for _, t := range targets {
		if t == p.self {
			continue
		}
		// post to /_geecache/peers
		url := fmt.Sprintf("http://%s%speers", t, p.basePath)
		go func(url string) {
			resp, err := http.Post(url, "application/octet-stream", bytes.NewReader(data))
			if err != nil {
				log.Printf("broadcast to %s failed: %v", url, err)
				return
			}
			resp.Body.Close()
		}(url)
	}
}

// StartHeartBeat 每5秒ping所有的节点
func (p *HTTPPool) StartHeartBeat() {
	go func() {
		ticker := time.NewTicker(time.Second * 5)
		for range ticker.C {
			p.checkPeers()
		}
	}()
}

func (p *HTTPPool) checkPeers() {
	p.mu.Lock()
	peers := p.peerListLocked()
	p.mu.Unlock()

	for _, peer := range peers {
		// 不向自己发送ping包
		if peer == p.self {
			continue
		}
		// 构造url
		url := peer + p.basePath + "ping"

		client := http.Client{
			Timeout: 1 * time.Second, // 设置请求超时时间
		}

		resp, err := client.Get(url)
		ok := err == nil && resp.StatusCode == 200

		p.mu.Lock()
		if ok {
			p.failed[peer] = 0
		} else {
			p.failed[peer]++
			log.Printf("[heartbeat] %s failed %d times\n", peer, p.failed[peer])
		}

		// 达到阈值 → 自动剔除该节点
		if p.failed[peer] >= 3 {
			log.Println("[heartbeat] removing dead peer:", peer)
			p.RemovePeer(peer)
			p.broadcastChange("remove", []string{peer})
		}
		p.mu.Unlock()
	}
}

var _ PeerGetter = (*httpGetter)(nil)
var _ PeerPicker = (*HTTPPool)(nil)
