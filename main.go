package main

import (
	"bilibili_livelikes/config"
	"bilibili_livelikes/redis"
	"bilibili_livelikes/router"
	liveLikesController "bilibili_livelikes/router/controller/liveLikes"
	"log"
)

func main() {
	//初始化config
	config.GetConfig()
	//初始化redis
	redis.InitRedis()
	liveLikesController.StartBackgroundTasks(10086)
	log.Println("redis init success")

	//启动HTTP服务
	err := router.InitServer()
	if err != nil {
		log.Println("GinServer error , " + err.Error())
		return
	} else {
		log.Println("gin init success  ")
	}
}
