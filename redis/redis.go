package redis

import (
	"bilibili_livelikes/config"
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/go-redis/redis/v8"
)

var Rdb *redis.Client
var Ctx = context.Background()

// InitRedis 初始化 Redis 客户端并检查连通性。
func InitRedis() {
	host := config.GetConfig().RedisConfig.RedisHost
	port := config.GetConfig().RedisConfig.RedisPort
	password := config.GetConfig().RedisConfig.RedisPassword
	db := config.GetConfig().RedisDb
	addr := host + ":" + strconv.Itoa(port)

	Rdb = redis.NewClient(&redis.Options{
		Addr:     addr,
		Password: password,
		DB:       db,
	})

	ctx, cancel := context.WithTimeout(Ctx, 3*time.Second)
	defer cancel()
	if err := Rdb.Ping(ctx).Err(); err != nil {
		panic(fmt.Errorf("redis connect failed: %w", err))
	}
}
