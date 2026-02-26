package repository

import (
	"context"
	"fmt"

	"excample_gobatch/internal/model"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

type InboundRepository struct {
	collection *mongo.Collection
}

func NewInboundRepository(db *mongo.Database, collection string) *InboundRepository {
	return &InboundRepository{collection: db.Collection(collection)}
}

func (r *InboundRepository) FetchReadyItems(ctx context.Context, limit int64) ([]model.InboundItemSource, error) {
	filter := bson.M{
		"processed":    true,
		"inbound_done": true,
	}

	findOpts := options.Find().SetSort(bson.D{{Key: "created_at", Value: 1}})
	if limit > 0 {
		findOpts.SetLimit(limit)
	}

	cursor, err := r.collection.Find(ctx, filter, findOpts)
	if err != nil {
		return nil, fmt.Errorf("find inbound items: %w", err)
	}
	defer cursor.Close(ctx)

	items := make([]model.InboundItemSource, 0)
	for cursor.Next(ctx) {
		var item model.InboundItemSource
		if err := cursor.Decode(&item); err != nil {
			return nil, fmt.Errorf("decode inbound item: %w", err)
		}
		items = append(items, item)
	}

	if err := cursor.Err(); err != nil {
		return nil, fmt.Errorf("iterate inbound cursor: %w", err)
	}

	return items, nil
}
