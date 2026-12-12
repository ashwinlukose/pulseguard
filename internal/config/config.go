package config

import (
	"os"
	"strconv"
)

type Config struct {
	Port           string
	KafkaBrokers   string
	RawTopic       string
	DatabaseURL    string
	RateLimitRPS   float64
	RateLimitBurst int
}

func Load() Config {
	rps, err := strconv.ParseFloat(getEnv("RATE_LIMIT_RPS", "500"), 64)
	if err != nil {
		rps = 500
	}
	burst, err := strconv.Atoi(getEnv("RATE_LIMIT_BURST", "1000"))
	if err != nil {
		burst = 1000
	}

	return Config{
		Port:           getEnv("PORT", "8080"),
		KafkaBrokers:   getEnv("KAFKA_BROKERS", "localhost:19092"),
		RawTopic:       getEnv("KAFKA_RAW_TOPIC", "telemetry.raw"),
		DatabaseURL:    getEnv("DATABASE_URL", "postgres://pulseguard:pulseguard_dev_password@localhost:5433/pulseguard?sslmode=disable"),
		RateLimitRPS:   rps,
		RateLimitBurst: burst,
	}
}

func getEnv(key, fallback string) string {
	if val, ok := os.LookupEnv(key); ok && val != "" {
		return val
	}
	return fallback
}