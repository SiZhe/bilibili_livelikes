package config

import (
	"log"
	"sync"

	"github.com/BurntSushi/toml"
	"github.com/joho/godotenv"
)

// redis
type RedisConfig struct {
	RedisPort     int    `toml:"port"`
	RedisDb       int    `toml:"db"`
	RedisHost     string `toml:"host"`
	RedisPassword string `toml:"password"`
}

type CommonConfig struct {
	ShardCount        int    `toml:"shardCount"`
	MaxUserLike       int    `toml:"maxUserLike"`
	AggregateInterval int    `toml:"aggregateInterval"`
	PubSubChannel     string `toml:"pubSubChannel"`
}

type MainConfig struct {
	Port    int    `toml:"port"`
	AppName string `toml:"appName"`
	Host    string `toml:"host"`
}

type Config struct {
	RedisConfig  `toml:"redisConfig"`
	MainConfig   `toml:"mainConfig"`
	CommonConfig `toml:"commonConfig"`
}

var config *Config
var once sync.Once

func InitConfig() error {
	_, err := toml.DecodeFile("config/config.toml", config)

	if err != nil {
		log.Fatal(err.Error())
		return err
	}
	return nil
}

func GetConfig() *Config {
	once.Do(func() {
		config = new(Config)
		_ = InitConfig()
		err := godotenv.Load(".env")
		if err != nil {
			panic(err)
		}
	})
	return config
}
