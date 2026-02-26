package jobs

import (
	"context"
	"fmt"
	"log"

	"excample_gobatch/internal/model"
)

type inboundSource interface {
	FetchReadyItems(ctx context.Context, limit int64) ([]model.InboundItemSource, error)
}

type outboundSink interface {
	UpsertOutboundItems(ctx context.Context, items []model.InboundItemSource) (int, error)
}

type InboundJob struct {
	inboundRepo  inboundSource
	outboundRepo outboundSink
	batchLimit   int64
}

func NewInboundJob(
	inboundRepo inboundSource,
	outboundRepo outboundSink,
	batchLimit int64,
) *InboundJob {
	return &InboundJob{
		inboundRepo:  inboundRepo,
		outboundRepo: outboundRepo,
		batchLimit:   batchLimit,
	}
}

func (j *InboundJob) Run(ctx context.Context) error {
	items, err := j.inboundRepo.FetchReadyItems(ctx, j.batchLimit)
	if err != nil {
		return fmt.Errorf("fetch inbound items: %w", err)
	}

	if len(items) == 0 {
		log.Println("[inbound] no ready inbound items")
		return nil
	}

	upserted, err := j.outboundRepo.UpsertOutboundItems(ctx, items)
	if err != nil {
		return fmt.Errorf("upsert outbound items: %w", err)
	}

	log.Printf("[inbound] synced %d item(s) from MongoDB to Postgres\n", upserted)
	return nil
}
