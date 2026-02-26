package main

import (
	"context"
	"errors"
	"log"
	"os/signal"
	"syscall"

	"excample_gobatch/internal/config"
	"excample_gobatch/internal/database"
	batchjobs "excample_gobatch/internal/jobs"
	"excample_gobatch/internal/repository"
	"excample_gobatch/internal/scheduler"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("load config: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	pgPool, err := database.NewPostgresPool(ctx, cfg.PostgresURL, cfg.DBTimeout)
	if err != nil {
		log.Fatalf("postgres init: %v", err)
	}
	defer pgPool.Close()

	dbInfoCtx, dbInfoCancel := context.WithTimeout(ctx, cfg.DBTimeout)
	var currentDB, searchPath string
	if err := pgPool.QueryRow(dbInfoCtx, `SELECT current_database(), current_setting('search_path')`).Scan(&currentDB, &searchPath); err != nil {
		log.Printf("postgres info query failed: %v\n", err)
	} else {
		log.Printf("postgres connected database=%s search_path=%s\n", currentDB, searchPath)
	}
	dbInfoCancel()

	mongoClient, err := database.NewMongoClient(ctx, cfg.MongoURI, cfg.DBTimeout)
	if err != nil {
		log.Fatalf("mongo init: %v", err)
	}
	defer func() {
		disconnectCtx, cancel := context.WithTimeout(context.Background(), cfg.DBTimeout)
		defer cancel()
		if err := mongoClient.Disconnect(disconnectCtx); err != nil && !errors.Is(err, context.Canceled) {
			log.Printf("mongo disconnect error: %v\n", err)
		}
	}()

	mongoDB := mongoClient.Database(cfg.MongoDatabase)

	inboundRepo := repository.NewInboundRepository(mongoDB, cfg.MongoCollection)
	outboundRepo := repository.NewOutboundRepository(pgPool)
	jobScheduleRepo := repository.NewJobScheduleRepository(pgPool)

	inboundJob := batchjobs.NewInboundJob(inboundRepo, outboundRepo, cfg.InboundBatchLimit)
	outboundJob := batchjobs.NewOutboundJob(outboundRepo)

	jobMap := map[string]scheduler.JobRunner{
		"inbound":  inboundJob,
		"outbound": outboundJob,
	}

	mgr := scheduler.NewManager(
		jobScheduleRepo,
		jobMap,
		cfg.SchedulerPollInterval,
		cfg.JobRunTimeout,
		cfg.DBTimeout,
	)

	log.Println("gobatch started")
	mgr.Start(ctx)
	log.Println("gobatch stopped")
}
