package configs

import (
	"flag"
	"log/slog"
	"os"
	"sync"

	"github.com/ilyakaznacheev/cleanenv"
	"github.com/joho/godotenv"
)

type Config struct {
	IsDebug *bool         `yaml:"is_debug" env:"IS_DEBUG" default:"false"`
	Listen  ListenConfig  `yaml:"listen"`
	Storage StorageConfig `yaml:"storage"`
	Alchemy AlchemyConfig `yaml:"alchemy"`
}

type ListenConfig struct {
	Type   string `yaml:"type" env:"LISTEN_TYPE" default:"http"`
	BindIP string `yaml:"bind_ip" env:"LISTEN_BIND_IP" default:"0.0.0.0"`
	Port   string `yaml:"port" env:"LISTEN_PORT" default:"8080"`
}

type StorageConfig struct {
	Host     string `yaml:"host" env:"POSTGRES_HOST" default:"localhost"`
	Port     string `yaml:"port" env:"POSTGRES_PORT" default:"5432"`
	Database string `yaml:"database" env:"POSTGRES_DATABASE" default:"metric-blockchain"`
	Username string `yaml:"username" env:"POSTGRES_USERNAME" default:"postgres"`
	Password string `yaml:"password" env:"POSTGRES_PASSWORD" default:"postgres"`
}

type AlchemyConfig struct {
	Mode        string `yaml:"mode" env:"ALCHEMY_MODE" default:"last"`
	NetworkName string `yaml:"network_name" env:"ALCHEMY_NETWORK_NAME" default:"ethereum"`
	BaseURL     string `yaml:"base_url" env:"BASE_URL" default:"://eth-mainnet.g.alchemy.com/v2/"`
	ApiKey      string `yaml:"api_key" env:"ALCHEMY_API_KEY"`
	Limiter     int    `yaml:"limiter" env:"ALCHEMY_LIMITER" default:"10"`
	MaxRetries  int    `yaml:"max_retries" env:"ALCHEMY_MAX_RETRIES" default:"5"`
	BatchSize   int    `yaml:"batch_size" env:"ALCHEMY_BATCH_SIZE" default:"100"`
	Start       uint64 `yaml:"start" env:"ALCHEMY_START" default:"0"`
	End         uint64 `yaml:"end" env:"ALCHEMY_END" default:"0"`
	Workers     int    `yaml:"workers" env:"ALCHEMY_WORKERS" default:"4"`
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

func GetConfig() *Config {
	once.Do(func() {
		err := godotenv.Load(dotEnvFileName)
		if err != nil {
			slog.Debug("No .env file found or unable to load .env", slog.String("error", err.Error()))
			os.Exit(1)
		}

		var configPath string

		flag.StringVar(&configPath, flagConfigPathName, "", "path to config file (e.g., ./configs/config.yaml)")
		flag.Parse()

		if path, ok := os.LookupEnv(envConfigPathName); ok {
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
	})

	return instance
}
