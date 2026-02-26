package jobs

import (
	"context"
	"errors"
	"testing"
	"time"

	"excample_gobatch/internal/model"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

type mockInboundSource struct {
	items    []model.InboundItemSource
	err      error
	gotLimit int64
}

func (m *mockInboundSource) FetchReadyItems(_ context.Context, limit int64) ([]model.InboundItemSource, error) {
	m.gotLimit = limit
	if m.err != nil {
		return nil, m.err
	}
	return m.items, nil
}

type mockOutboundSink struct {
	called   bool
	gotItems []model.InboundItemSource
	upserted int
	err      error
}

func (m *mockOutboundSink) UpsertOutboundItems(_ context.Context, items []model.InboundItemSource) (int, error) {
	m.called = true
	m.gotItems = append([]model.InboundItemSource(nil), items...)
	if m.err != nil {
		return 0, m.err
	}
	return m.upserted, nil
}

func TestInboundJobRunSuccess(t *testing.T) {
	items := []model.InboundItemSource{
		{
			ID:              primitive.NewObjectID(),
			CustomerName:    "Tyrell Corp",
			Amount:          320.4,
			ProcessedAmount: 358.848,
			ProcessedAt:     time.Now().UTC(),
		},
	}

	inbound := &mockInboundSource{items: items}
	outbound := &mockOutboundSink{upserted: 1}
	job := NewInboundJob(inbound, outbound, 1000)

	if err := job.Run(context.Background()); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if inbound.gotLimit != 1000 {
		t.Fatalf("FetchReadyItems limit = %d, want 1000", inbound.gotLimit)
	}
	if !outbound.called {
		t.Fatalf("expected outbound upsert to be called")
	}
	if len(outbound.gotItems) != 1 {
		t.Fatalf("upsert item count = %d, want 1", len(outbound.gotItems))
	}
}

func TestInboundJobRunNoItems(t *testing.T) {
	inbound := &mockInboundSource{items: nil}
	outbound := &mockOutboundSink{upserted: 0}
	job := NewInboundJob(inbound, outbound, 50)

	if err := job.Run(context.Background()); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if outbound.called {
		t.Fatalf("did not expect outbound upsert call when no items")
	}
}

func TestInboundJobRunFetchError(t *testing.T) {
	inbound := &mockInboundSource{err: errors.New("mongo unavailable")}
	outbound := &mockOutboundSink{}
	job := NewInboundJob(inbound, outbound, 10)

	err := job.Run(context.Background())
	if err == nil {
		t.Fatalf("expected error, got nil")
	}
	if outbound.called {
		t.Fatalf("outbound upsert should not be called on fetch error")
	}
}
