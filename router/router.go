package router

import (
	"bilibili_livelikes/config"
	"fmt"

	"github.com/gin-gonic/gin"
)

func initRouter() *gin.Engine {
	r := gin.Default()
	//gin.SetMode("release")

	enterRouter := r.Group("/api")

	//直播点赞接口
	{
		LiveLikesGroup := enterRouter.Group("/livelikes")
		LiveLikesRouter(LiveLikesGroup)
	}

	return r
}

// 初始化应用
func InitServer() error {
	r := initRouter()
	return r.Run(fmt.Sprintf("%s:%d", config.GetConfig().MainConfig.Host, config.GetConfig().MainConfig.Port))
}
