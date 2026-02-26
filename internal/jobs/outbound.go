package jobs

import (
	"context"
	"fmt"
	"log"
)

type outboundMetrics interface {
	ComputeAverageDifference(ctx context.Context) (int64, float64, error)
}

type OutboundJob struct {
	outboundRepo outboundMetrics
}

func NewOutboundJob(outboundRepo outboundMetrics) *OutboundJob {
	return &OutboundJob{outboundRepo: outboundRepo}
}

func (j *OutboundJob) Run(ctx context.Context) error {
	count, avgDiff, err := j.outboundRepo.ComputeAverageDifference(ctx)
	if err != nil {
		return fmt.Errorf("compute average difference: %w", err)
	}

	log.Printf("[outbound] records=%d avg_difference(processed-original)=%.4f\n", count, avgDiff)
	return nil
}
