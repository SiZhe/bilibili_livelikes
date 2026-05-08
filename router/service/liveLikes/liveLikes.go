package liveLikes

import (
	appredis "bilibili_livelikes/redis"
	"sync"
	"time"

	redisv8 "github.com/go-redis/redis/v8"
)

// Like 执行点赞业务
func Like(roomId, userId int64) (bool, error) { return appredis.Like(roomId, userId) }

// AggregateRoomTotal 汇总房间点赞总数
func AggregateRoomTotal(roomId int64) (int64, error) { return appredis.AggregateRoomTotal(roomId) }

// SetRoomTotal 保存房间点赞总数
func SetRoomTotal(roomId, total int64) error { return appredis.SetRoomTotal(roomId, total) }

// GetRoomTotal 获取房间点赞总数
func GetRoomTotal(roomId int64) (int64, bool) { return appredis.GetRoomTotal(roomId) }

// PublishBroadcastMsg 发布点赞总数广播
func PublishBroadcastMsg(roomId int64, total int64) error {
	return appredis.PublishBroadcastMsg(roomId, total)
}

// SubscribeBroadcast 订阅点赞广播
func SubscribeBroadcast() *redisv8.PubSub { return appredis.SubscribeBroadcast() }

// AggregateInterval 返回聚合周期
func AggregateInterval() time.Duration { return appredis.AggregateInterval() }

// RoomHub 维护一个房间下的 SSE 客户端列表
type RoomHub struct {
	mu      sync.RWMutex
	clients map[chan string]struct{}
}

// newRoomHub 创建一个房间连接集线器
func newRoomHub() *RoomHub { return &RoomHub{clients: make(map[chan string]struct{})} }

// Add 注册一个 SSE 客户端
func (h *RoomHub) Add(ch chan string) { h.mu.Lock(); defer h.mu.Unlock(); h.clients[ch] = struct{}{} }

// Remove 删除一个 SSE 客户端
func (h *RoomHub) Remove(ch chan string) { h.mu.Lock(); defer h.mu.Unlock(); delete(h.clients, ch) }

// Snapshot 获取当前所有客户端快照
func (h *RoomHub) Snapshot() []chan string {
	h.mu.RLock()
	defer h.mu.RUnlock()
	res := make([]chan string, 0, len(h.clients))
	for ch := range h.clients {
		res = append(res, ch)
	}
	return res
}

var SseHub sync.Map // roomId(int64) -> *RoomHub

// GetOrCreateRoomHub 获取或创建指定房间的连接集线器
func GetOrCreateRoomHub(roomId int64) *RoomHub {
	if h, ok := SseHub.Load(roomId); ok {
		return h.(*RoomHub)
	}
	h := newRoomHub()
	actual, _ := SseHub.LoadOrStore(roomId, h)
	return actual.(*RoomHub)
}
