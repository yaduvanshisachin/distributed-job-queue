package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"jobqueue/internal/config"
	"jobqueue/internal/queue"
	"jobqueue/internal/store"
	"jobqueue/internal/worker"
	"jobqueue/migrations"
)

func main() {
	log := slog.New(slog.NewTextHandler(os.Stdout, nil))
	cfg := config.Load()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	st, err := store.New(ctx, cfg.DatabaseURL)
	if err != nil {
		log.Error("connect postgres", "err", err)
		os.Exit(1)
	}
	defer st.Close()

	if cfg.AutoMigrate {
		if err := st.Migrate(ctx, migrations.FS); err != nil {
			log.Error("migrate", "err", err)
			os.Exit(1)
		}
	}

	q := queue.New(cfg.RedisAddr, cfg.RedisPass, cfg.RedisDB)
	defer q.Close()
	if err := q.Ping(ctx); err != nil {
		log.Error("connect redis", "err", err)
		os.Exit(1)
	}

	reg := worker.NewRegistry()
	worker.RegisterDemoHandlers(reg)
	// Register your own handlers here:
	// reg.Register("send_email", sendEmailHandler)

	w := worker.New(worker.Config{
		ID:              workerID(),
		Queues:          cfg.WorkerQueues,
		Concurrency:     cfg.WorkerConcurrency,
		Lease:           cfg.LeaseDuration,
		ShutdownTimeout: cfg.WorkerShutdownTimeout,
	}, st, q, reg, log)

	if err := w.Run(ctx); err != nil {
		log.Error("worker", "err", err)
		os.Exit(1)
	}
}

func workerID() string {
	host, _ := os.Hostname()
	b := make([]byte, 4)
	_, _ = rand.Read(b)
	return fmt.Sprintf("%s-%s", host, hex.EncodeToString(b))
}
