package redis

import (
	"bilibili_livelikes/config"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"strconv"
	"time"

	"github.com/go-redis/redis/v8"
)

/*
	对redis的操作
*/

const likeLuaScript = `
local userKey = KEYS[1]
local shardKey = KEYS[2]
local maxCnt = tonumber(ARGV[1])
local ttl = tonumber(ARGV[2])

local cur = tonumber(redis.call('GET', userKey) or '0')
if cur >= maxCnt then
    return 0
end
redis.call('INCR', userKey)
redis.call('INCR', shardKey)
redis.call('EXPIRE', userKey, ttl)
redis.call('EXPIRE', shardKey, ttl)
return 1
`

// BroadcastMsg 是广播点赞总数的消息结构
type BroadcastMsg struct {
	RoomId int64 `json:"room_id"`
	Total  int64 `json:"total"`
}

// ShardCount 返回房间点赞分片数
func ShardCount() int {
	if v := config.GetConfig().CommonConfig.ShardCount; v > 0 {
		return v
	}
	return 16
}

// maxUserLike 返回单用户最大点赞次数
func maxUserLike() int {
	if v := config.GetConfig().CommonConfig.MaxUserLike; v > 0 {
		return v
	}
	return 10
}

// aggregateInterval 返回聚合间隔
func aggregateInterval() time.Duration {
	v := config.GetConfig().CommonConfig.AggregateInterval
	if v <= 0 {
		return 200 * time.Millisecond
	}
	return time.Duration(v) * time.Millisecond
}

// pubSubChannel 返回广播频道名
func pubSubChannel() string {
	if v := config.GetConfig().CommonConfig.PubSubChannel; v != "" {
		return v
	}
	return "live:like:broadcast"
}

// getShardIndex 根据 userId 计算分片下标
func getShardIndex(userId int64) int {
	h := fnv.New32a()
	_, _ = h.Write([]byte(strconv.FormatInt(userId, 10)))
	return int(h.Sum32()) % ShardCount()
}

// getShardKey 生成直播间分片 key
func getShardKey(roomId int64, shardIdx int) string {
	return fmt.Sprintf("live:%d:like:s%d", roomId, shardIdx)
}

// getUserLikeKey 生成用户点赞次数 key
func getUserLikeKey(roomId, userId int64) string {
	return fmt.Sprintf("live:%d:like:user:%d", roomId, userId)
}

// getTotalKey 生成直播间总点赞数 key
func getTotalKey(roomId int64) string {
	return fmt.Sprintf("live:%d:like:total", roomId)
}

// Like 执行原子点赞与限次校验
func Like(roomId, userId int64) (bool, error) {
	shardIdx := getShardIndex(userId)
	userKey := getUserLikeKey(roomId, userId)
	shardKey := getShardKey(roomId, shardIdx)
	ttl := int((24 * time.Hour).Seconds())

	resp, err := Rdb.Eval(Ctx, likeLuaScript, []string{userKey, shardKey}, maxUserLike(), ttl).Result()
	if err != nil {
		return false, err
	}
	return resp.(int64) == 1, nil
}

// AggregateRoomTotal 汇总房间所有分片的点赞数
func AggregateRoomTotal(roomId int64) (int64, error) {
	keys := make([]string, 0, ShardCount())
	for i := 0; i < ShardCount(); i++ {
		keys = append(keys, getShardKey(roomId, i))
	}

	vals, err := Rdb.MGet(Ctx, keys...).Result()
	if err != nil {
		return 0, err
	}

	var total int64
	for _, v := range vals {
		if v == nil {
			continue
		}
		switch vv := v.(type) {
		case string:
			n, _ := strconv.ParseInt(vv, 10, 64)
			total += n
		case int64:
			total += vv
		}
	}
	return total, nil
}

// SetRoomTotal 缓存房间总点赞数
func SetRoomTotal(roomId, total int64) error {
	return Rdb.Set(Ctx, getTotalKey(roomId), total, 24*time.Hour).Err()
}

// GetRoomTotal 读取房间总点赞数
func GetRoomTotal(roomId int64) (int64, bool) {
	val, err := Rdb.Get(Ctx, getTotalKey(roomId)).Result()
	if err != nil {
		return 0, false
	}
	n, err := strconv.ParseInt(val, 10, 64)
	if err != nil {
		return 0, false
	}
	return n, true
}

// PublishBroadcastMsg 发布点赞总数广播消息
func PublishBroadcastMsg(roomId int64, total int64) error {
	msg := BroadcastMsg{RoomId: roomId, Total: total}
	data, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	return Rdb.Publish(Ctx, pubSubChannel(), string(data)).Err()
}

// SubscribeBroadcast 订阅点赞广播频道
func SubscribeBroadcast() *redis.PubSub {
	return Rdb.Subscribe(Ctx, pubSubChannel())
}

// AggregateInterval 返回当前聚合间隔
func AggregateInterval() time.Duration {
	return aggregateInterval()
}
