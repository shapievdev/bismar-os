package outbox

import (
	"time"

	"go.opentelemetry.io/otel/attribute"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func nowProto() *timestamppb.Timestamp {
	return timestamppb.New(time.Now().UTC())
}

func attributeEventType(eventType string) attribute.KeyValue {
	return attribute.String("bismar.event.type", eventType)
}

func attributeAggregateID(id string) attribute.KeyValue {
	return attribute.String("bismar.aggregate.id", id)
}

func attributeSchemaID(id int32) attribute.KeyValue {
	return attribute.Int("bismar.event.schema_id", int(id))
}
