package config

import (
	"fmt"
	"strings"

	"github.com/spf13/viper"
	"go.uber.org/zap"
)

type Config struct {
	Server   ServerConfig   `mapstructure:"server"`
	Worker   WorkerConfig   `mapstructure:"worker"`
	Queue    QueueConfig    `mapstructure:"queue"`
	Rate     RateConfig     `mapstructure:"rate"`
	Retry    RetryConfig    `mapstructure:"retry"`
	Storage  StorageConfig  `mapstructure:"storage"`
	Log      LogConfig      `mapstructure:"log"`
}

type ServerConfig struct {
	Port int    `mapstructure:"port"`
	Host string `mapstructure:"host"`
	Mode string `mapstructure:"mode"`
}

type WorkerConfig struct {
	Count int `mapstructure:"count"`
}

type QueueConfig struct {
	HighCapacity   int `mapstructure:"high_capacity"`
	NormalCapacity int `mapstructure:"normal_capacity"`
	LowCapacity    int `mapstructure:"low_capacity"`
}

type RateConfig struct {
	DedupWindowSec  int `mapstructure:"dedup_window_sec"`
	HourlyLimit     int `mapstructure:"hourly_limit"`
}

type RetryConfig struct {
	MaxRetries    int      `mapstructure:"max_retries"`
	BackoffSecs   []int    `mapstructure:"backoff_secs"`
	ChannelDisableSec int `mapstructure:"channel_disable_sec"`
}

type StorageConfig struct {
	DataDir          string `mapstructure:"data_dir"`
	DeadletterFile   string `mapstructure:"deadletter_file"`
	ChannelsFile     string `mapstructure:"channels_file"`
	TemplatesFile    string `mapstructure:"templates_file"`
	RecipientsFile   string `mapstructure:"recipients_file"`
	SyncIntervalSec  int    `mapstructure:"sync_interval_sec"`
}

type LogConfig struct {
	Level  string `mapstructure:"level"`
	Format string `mapstructure:"format"`
}

var AppConfig *Config

func Load(configPath string) (*Config, error) {
	v := viper.New()
	v.SetConfigName("config")
	v.SetConfigType("yaml")
	v.AddConfigPath(configPath)
	v.AddConfigPath(".")
	v.AddConfigPath("./config")

	v.SetEnvPrefix("PUSH")
	v.SetEnvKeyReplacer(strings.NewReplacer(".", "_"))
	v.AutomaticEnv()

	v.SetDefault("server.port", 8080)
	v.SetDefault("server.host", "0.0.0.0")
	v.SetDefault("server.mode", "release")

	v.SetDefault("worker.count", 8)

	v.SetDefault("queue.high_capacity", 10000)
	v.SetDefault("queue.normal_capacity", 10000)
	v.SetDefault("queue.low_capacity", 10000)

	v.SetDefault("rate.dedup_window_sec", 60)
	v.SetDefault("rate.hourly_limit", 10)

	v.SetDefault("retry.max_retries", 5)
	v.SetDefault("retry.backoff_secs", []int{1, 5, 30, 120, 600})
	v.SetDefault("retry.channel_disable_sec", 300)

	v.SetDefault("storage.data_dir", "./data")
	v.SetDefault("storage.deadletter_file", "deadletter.json")
	v.SetDefault("storage.channels_file", "channels.json")
	v.SetDefault("storage.templates_file", "templates.json")
	v.SetDefault("storage.recipients_file", "recipients.json")
	v.SetDefault("storage.sync_interval_sec", 30)

	v.SetDefault("log.level", "info")
	v.SetDefault("log.format", "json")

	if err := v.ReadInConfig(); err != nil {
		if _, ok := err.(viper.ConfigFileNotFoundError); ok {
			zap.L().Warn("config file not found, using defaults and env vars")
		} else {
			return nil, fmt.Errorf("read config error: %w", err)
		}
	}

	var cfg Config
	if err := v.Unmarshal(&cfg); err != nil {
		return nil, fmt.Errorf("unmarshal config error: %w", err)
	}

	AppConfig = &cfg
	return &cfg, nil
}
