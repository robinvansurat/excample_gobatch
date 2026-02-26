package config

import (
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/joho/godotenv"
)

// Config keeps all runtime settings for the batch app.
type Config struct {
	MongoURI              string
	MongoDatabase         string
	MongoCollection       string
	PostgresURL           string
	SchedulerPollInterval time.Duration
	InboundBatchLimit     int64
	JobRunTimeout         time.Duration
	DBTimeout             time.Duration
}

func Load() (Config, error) {
	// Best-effort load from local .env; exported env vars still take precedence.
	_ = godotenv.Load()

	cfg := Config{
		MongoURI:              getEnv("MONGO_URI", "mongodb://localhost:27017"),
		MongoDatabase:         getEnv("MONGO_DB", "batch_demo"),
		MongoCollection:       getEnv("MONGO_COLLECTION", "inbound_items"),
		PostgresURL:           os.Getenv("POSTGRES_URL"),
		SchedulerPollInterval: getDuration("SCHEDULER_POLL_INTERVAL", 15*time.Second),
		InboundBatchLimit:     getInt64("INBOUND_BATCH_LIMIT", 1000),
		JobRunTimeout:         getDuration("JOB_RUN_TIMEOUT", 10*time.Minute),
		DBTimeout:             getDuration("DB_TIMEOUT", 10*time.Second),
	}

	if cfg.PostgresURL == "" {
		return Config{}, fmt.Errorf("POSTGRES_URL is required")
	}
	pgCfg, err := pgxpool.ParseConfig(cfg.PostgresURL)
	if err != nil {
		return Config{}, fmt.Errorf("invalid POSTGRES_URL: %w", err)
	}
	if pgCfg.ConnConfig.Database == "" {
		return Config{}, fmt.Errorf("POSTGRES_URL must include a database name, example: postgres://user:pass@host:5432/your_db?sslmode=disable")
	}

	if cfg.InboundBatchLimit <= 0 {
		cfg.InboundBatchLimit = 1000
	}

	return cfg, nil
}

func getEnv(key, def string) string {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	return v
}

func getDuration(key string, def time.Duration) time.Duration {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	parsed, err := time.ParseDuration(v)
	if err != nil {
		return def
	}
	return parsed
}

func getInt64(key string, def int64) int64 {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	parsed, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return def
	}
	return parsed
}
