package config

import (
	"os"
	"strconv"
	"strings"
	"time"
)

// Config holds all runtime configuration resolved from environment variables.
type Config struct {
	// HTTP
	HTTPAddr string // HTTP_ADDR

	// Kafka
	KafkaBrokers  []string // KAFKA_BROKERS  (comma-separated)
	KafkaRawTopic string   // KAFKA_RAW_TOPIC
	KafkaGroupID  string   // KAFKA_GROUP_ID

	// MongoDB  (cold storage: raw logs, classified logs, snapshots, suppressed)
	MongoURI      string // MONGO_URI
	MongoDatabase string // MONGO_DATABASE

	// PostgreSQL  (control plane: stop-list, audit log)
	PostgresDSN string // POSTGRES_DSN

	// Window
	WindowSeconds int // WINDOW_SECONDS — sliding-window duration (default: 300)

	// Snapshot builder
	SnapshotInterval time.Duration // SNAPSHOT_INTERVAL (e.g. "30s")

	// Top-K
	TopK int // TOP_K — how many entries are kept in the pre-built snapshot

	// Abuse / rate-limiting
	ActorQueryLimit int // ACTOR_QUERY_LIMIT — identical queries per actor per window
}

func Load() Config {
	return Config{
		HTTPAddr:         getEnv("HTTP_ADDR", ":8080"),
		KafkaBrokers:     strings.Split(getEnv("KAFKA_BROKERS", "localhost:9092"), ","),
		KafkaRawTopic:    getEnv("KAFKA_RAW_TOPIC", "search.events.raw"),
		KafkaGroupID:     getEnv("KAFKA_GROUP_ID", "trend-service"),
		MongoURI:         getEnv("MONGO_URI", "mongodb://localhost:27017"),
		MongoDatabase:    getEnv("MONGO_DATABASE", "trend_service"),
		PostgresDSN:      getEnv("POSTGRES_DSN", "postgres://trend:trend@localhost:5432/trend?sslmode=disable"),
		WindowSeconds:    getInt("WINDOW_SECONDS", 300),
		SnapshotInterval: getDuration("SNAPSHOT_INTERVAL", 30*time.Second),
		TopK:             getInt("TOP_K", 100),
		ActorQueryLimit:  getInt("ACTOR_QUERY_LIMIT", 5),
	}
}

func getEnv(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func getInt(key string, def int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}

func getDuration(key string, def time.Duration) time.Duration {
	if v := os.Getenv(key); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
	}
	return def
}
