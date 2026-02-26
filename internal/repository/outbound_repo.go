package repository

import (
	"context"
	"fmt"
	"time"

	"excample_gobatch/internal/model"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type OutboundRepository struct {
	pool *pgxpool.Pool
}

func NewOutboundRepository(pool *pgxpool.Pool) *OutboundRepository {
	return &OutboundRepository{pool: pool}
}

func (r *OutboundRepository) UpsertOutboundItems(ctx context.Context, items []model.InboundItemSource) (int, error) {
	if len(items) == 0 {
		return 0, nil
	}

	const q = `
INSERT INTO public.outbound_items (
	source_id,
	customer_name,
	original_amount,
	processed_amount,
	processed_at,
	created_at,
	updated_at
) VALUES ($1, $2, $3, $4, $5, $6, NOW())
ON CONFLICT (source_id)
DO UPDATE SET
	customer_name = EXCLUDED.customer_name,
	original_amount = EXCLUDED.original_amount,
	processed_amount = EXCLUDED.processed_amount,
	processed_at = EXCLUDED.processed_at,
	updated_at = NOW();`

	batch := &pgx.Batch{}
	for _, it := range items {
		processedAt := it.ProcessedAt
		if processedAt.IsZero() {
			processedAt = time.Now().UTC()
		}

		createdAt := it.CreatedAt
		if createdAt.IsZero() {
			createdAt = time.Now().UTC()
		}

		batch.Queue(
			q,
			it.ID.Hex(),
			it.CustomerName,
			it.Amount,
			it.ProcessedAmount,
			processedAt,
			createdAt,
		)
	}

	results := r.pool.SendBatch(ctx, batch)

	for i := 0; i < len(items); i++ {
		if _, err := results.Exec(); err != nil {
			return i, fmt.Errorf("upsert outbound item %d: %w", i, err)
		}
	}

	if err := results.Close(); err != nil {
		return len(items), fmt.Errorf("close outbound upsert batch: %w", err)
	}

	return len(items), nil
}

func (r *OutboundRepository) ComputeAverageDifference(ctx context.Context) (int64, float64, error) {
	const q = `
SELECT
	COUNT(*)::bigint,
	COALESCE(AVG((processed_amount - original_amount)::float8), 0)
FROM public.outbound_items;`

	var count int64
	var avg float64
	if err := r.pool.QueryRow(ctx, q).Scan(&count, &avg); err != nil {
		return 0, 0, fmt.Errorf("compute average difference: %w", err)
	}

	return count, avg, nil
}
