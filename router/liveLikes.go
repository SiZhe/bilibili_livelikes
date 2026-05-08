package router

import (
	"bilibili_livelikes/router/controller/liveLikes"

	"github.com/gin-gonic/gin"
)

func LiveLikesRouter(r *gin.RouterGroup) {
	// 用户点赞
	r.POST("/like", liveLikes.Like)
	// 获取直播间点赞数量-sse
	r.GET("/like-count", liveLikes.LikeCount)
}
