package liveLikes

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"bilibili_livelikes/router/service/liveLikes"

	"github.com/gin-gonic/gin"
)

// likeReq 是点赞接口请求参数
type likeReq struct {
	RoomId int64 `json:"room_id" binding:"required"`
	UserId int64 `json:"user_id" binding:"required"`
}

// Like 处理用户点赞请求
func Like(c *gin.Context) {
	var req likeReq
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"code": 200, "msg": "参数错误"})
		return
	}

	ok, err := liveLikes.Like(req.RoomId, req.UserId)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"code": 200, "msg": "服务异常"})
		return
	}
	if !ok {
		c.JSON(http.StatusOK, gin.H{"code": 200, "msg": "已达到单用户10次点赞上限"})
		return
	}

	if total, ok := liveLikes.GetRoomTotal(req.RoomId); ok {
		c.JSON(http.StatusOK, gin.H{"code": 200, "msg": "点赞成功", "like_total": total + 1})
		return
	}
	c.JSON(http.StatusOK, gin.H{"code": 200, "msg": "点赞成功"})
}

// LikeCount 提供直播间点赞数的 SSE 推送
func LikeCount(c *gin.Context) {
	roomIdStr := c.Query("room_id")
	roomId, err := strconv.ParseInt(roomIdStr, 10, 64)
	if err != nil || roomId <= 0 {
		c.String(http.StatusBadRequest, "room_id 不能为空")
		return
	}

	c.Writer.Header().Set("Content-Type", "text/event-stream")
	c.Writer.Header().Set("Cache-Control", "no-cache")
	c.Writer.Header().Set("Connection", "keep-alive")
	c.Writer.Header().Set("X-Accel-Buffering", "no")

	msgCh := make(chan string, 16)
	h := liveLikes.GetOrCreateRoomHub(roomId)
	h.Add(msgCh)
	defer func() {
		h.Remove(msgCh)
		close(msgCh)
	}()

	if total, ok := liveLikes.GetRoomTotal(roomId); ok {
		_, _ = c.Writer.WriteString(fmt.Sprintf("data: {\"like_total\":%d}\n\n", total))
		c.Writer.Flush()
	}

	for {
		select {
		case msg := <-msgCh:
			_, _ = c.Writer.WriteString(msg)
			c.Writer.Flush()
		case <-c.Request.Context().Done():
			return
		}
	}
}

// StartBackgroundTasks 启动广播订阅和房间聚合任务
func StartBackgroundTasks(roomIDs ...int64) {
	go func() {
		pubsub := liveLikes.SubscribeBroadcast()
		defer pubsub.Close()
		for msg := range pubsub.Channel() {
			var data struct {
				RoomId int64 `json:"room_id"`
				Total  int64 `json:"total"`
			}
			if err := json.Unmarshal([]byte(msg.Payload), &data); err != nil {
				continue
			}
			if h, ok := liveLikes.SseHub.Load(data.RoomId); ok {
				for _, ch := range h.(*liveLikes.RoomHub).Snapshot() {
					select {
					case ch <- fmt.Sprintf("data: {\"like_total\":%d}\n\n", data.Total):
					default:
					}
				}
			}
		}
	}()

	for _, roomID := range roomIDs {
		go func(id int64) {
			ticker := time.NewTicker(liveLikes.AggregateInterval())
			defer ticker.Stop()
			for range ticker.C {
				total, err := liveLikes.AggregateRoomTotal(id)
				if err != nil {
					continue
				}
				_ = liveLikes.SetRoomTotal(id, total)
				_ = liveLikes.PublishBroadcastMsg(id, total)
			}
		}(roomID)
	}
}
