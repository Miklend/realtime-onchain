package configs

import (
	"flag"
	"log/slog"
	"os"
	"realtime-onchain/pkg/logging"
	"sync"

	"github.com/ilyakaznacheev/cleanenv"
	"github.com/joho/godotenv"
)

type Config struct {
	IsDebug        *bool            `yaml:"is_debug" env:"IS_DEBUG" default:"false"`
	Listen         ListenConfig     `yaml:"listen"`
	Kafka          KafkaConfig      `yaml:"kafka"`
	Historical     HistoricalConfig `yaml:"node_historical"`
	RealtimeConfig RealtimeConfig   `yaml:"node_realtime"`
	AlchemyConfig  AlchemyConfig    `yaml:"alchemy"`
}

type ListenConfig struct {
	Type   string `yaml:"type" env:"LISTEN_TYPE" default:"http"`
	BindIP string `yaml:"bind_ip" env:"LISTEN_BIND_IP" default:"0.0.0.0"`
	Port   string `yaml:"port" env:"LISTEN_PORT" default:"8080"`
}

type HistoricalConfig struct {
	Alchemy                  AlchemyConfig `yaml:"alchemy"`
	RequestPerSecond         int           `yaml:"request_per_second" env:"HISTORICAL_REQUESTS_PER_SECOND" default:"5"`
	ComputeUnitsPer10seconds int           `yaml:"compute_units_per_10seconds" env:"HISTORICAL_COMPUTE_UNITS_PER_10SECONDS" default:"1000"`
	ComputeUnitsPerSecond    int           `yaml:"compute_units_per_second" env:"HISTORICAL_COMPUTE_UNITS_PER_SECOND" default:"10000"`
	MaxRetries               int           `yaml:"max_retries" env:"HISTORICAL_MAX_RETRIES" default:"5"`
	ApiKeys                  []string      `yaml:"api_keys"`
}

type RealtimeConfig struct {
	Alchemy    AlchemyConfig `yaml:"alchemy"`
	ApiKey     string        `yaml:"api_key" env:"REALTIME_API_KEY"`
	Limiter    int           `yaml:"limiter" env:"REALTIME_LIMITER" default:"25"`
	MaxRetries int           `yaml:"max_retries" env:"REALTIME_MAX_RETRIES" default:"3"`
}

type AlchemyConfig struct {
	NetworkName string `yaml:"network_name" env:"ALCHEMY_NETWORK_NAME" default:"ethereum"`
	BaseURL     string `yaml:"base_url" env:"BASE_URL" default:""`
	ApiKey      string `yaml:"api_key" env:"ALCHEMY_API_KEY"`
}

type KafkaConfig struct {
	Topic  string `yaml:"topic" env:"KAFKA_TOPIC" default:"eth-blocks"`
	Broker string `yaml:"url_kafka" default:"localhost:9092"`
}

const (
	flagConfigPathName = "configs"
	envConfigPathName  = "CONFIG_PATH"
	dotEnvFileName     = ".env"
)

var (
	instance *Config
	once     sync.Once
)

func GetConfig(logger *logging.Logger) *Config {
	logger.Debug("start get config")

	once.Do(func() {
		// Загружаем .env, но не падаем, если файла нет
		_ = godotenv.Load(dotEnvFileName)

		var configPath string
		flag.StringVar(&configPath, flagConfigPathName, "", "path to config file (e.g., ./configs/config.yaml)")
		flag.Parse()

		// Перезаписываем путь переменной окружения, если есть
		if path, ok := os.LookupEnv(envConfigPathName); ok && path != "" {
			configPath = path
		}

		instance = &Config{}

		if readErr := cleanenv.ReadConfig(configPath, instance); readErr != nil {
			description, descrErr := cleanenv.GetDescription(instance, nil)
			if descrErr != nil {
				panic(descrErr)
			}

			slog.Error(
				"Failed to read config. Ensure 'config.yaml' exists or all required env variables are set.",
				slog.String("error", readErr.Error()),
				slog.String("config_path", configPath),
				slog.String("description", description),
			)
			os.Exit(1)
		}

		logger.Debug("config loaded successfully", slog.Any("config", instance))
	})

	return instance
}
