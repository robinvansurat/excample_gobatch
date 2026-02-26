package model

import (
	"time"

	"go.mongodb.org/mongo-driver/bson/primitive"
)

// InboundItemSource maps a MongoDB document from batch_demo.inbound_items.
type InboundItemSource struct {
	ID              primitive.ObjectID `bson:"_id"`
	CustomerName    string             `bson:"customer_name"`
	Amount          float64            `bson:"amount"`
	InboundDone     bool               `bson:"inbound_done"`
	OutboundDone    bool               `bson:"outbound_done"`
	Processed       bool               `bson:"processed"`
	ProcessedAmount float64            `bson:"processed_amount"`
	InboundAt       time.Time          `bson:"inbound_at"`
	CreatedAt       time.Time          `bson:"created_at"`
	ProcessedAt     time.Time          `bson:"processed_at"`
}
