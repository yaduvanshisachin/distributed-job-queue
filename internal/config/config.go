// Package config loads process configuration from environment variables.
package config

import (
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	HTTPAddr    string
	DatabaseURL string
	RedisAddr   string
	RedisPass   string
	RedisDB     int
	AutoMigrate bool

	// Worker settings.
	WorkerQueues          []string
	WorkerConcurrency     int
	LeaseDuration         time.Duration
	WorkerShutdownTimeout time.Duration
}

func Load() Config {
	return Config{
		HTTPAddr:    env("HTTP_ADDR", ":8080"),
		DatabaseURL: env("DATABASE_URL", "postgres://jobqueue:jobqueue@localhost:5432/jobqueue?sslmode=disable"),
		RedisAddr:   env("REDIS_ADDR", "localhost:6379"),
		RedisPass:   env("REDIS_PASSWORD", ""),
		RedisDB:     envInt("REDIS_DB", 0),
		AutoMigrate: env("AUTO_MIGRATE", "true") == "true",

		WorkerQueues:          splitCSV(env("WORKER_QUEUES", "default")),
		WorkerConcurrency:     envInt("WORKER_CONCURRENCY", 10),
		LeaseDuration:         time.Duration(envInt("LEASE_SECONDS", 60)) * time.Second,
		WorkerShutdownTimeout: time.Duration(envInt("SHUTDOWN_TIMEOUT_SECONDS", 30)) * time.Second,
	}
}

func env(k, def string) string {
	if v, ok := os.LookupEnv(k); ok && v != "" {
		return v
	}
	return def
}

func envInt(k string, def int) int {
	if v, ok := os.LookupEnv(k); ok {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}

func splitCSV(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}
