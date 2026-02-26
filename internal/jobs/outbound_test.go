package jobs

import (
	"context"
	"errors"
	"testing"
)

type mockOutboundMetrics struct {
	count int64
	avg   float64
	err   error
}

func (m *mockOutboundMetrics) ComputeAverageDifference(_ context.Context) (int64, float64, error) {
	if m.err != nil {
		return 0, 0, m.err
	}
	return m.count, m.avg, nil
}

func TestOutboundJobRunSuccess(t *testing.T) {
	metrics := &mockOutboundMetrics{count: 3, avg: 12.34}
	job := NewOutboundJob(metrics)

	if err := job.Run(context.Background()); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
}

func TestOutboundJobRunError(t *testing.T) {
	metrics := &mockOutboundMetrics{err: errors.New("query failed")}
	job := NewOutboundJob(metrics)

	err := job.Run(context.Background())
	if err == nil {
		t.Fatalf("expected error, got nil")
	}
}
