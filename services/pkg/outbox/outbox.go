// Package outbox implements the write side of the transactional outbox pattern.
//
// Why this exists at all: a service that writes to the database and then
// publishes to Kafka has two failure windows — crash after commit (event lost)
// and crash after publish (phantom event). Writing the event into a table in the
// same transaction as the business data closes both: there is exactly one commit,
// and publication is someone else's job (Debezium reading the WAL).
//
// orders_outbox is a *local* Citus table on the coordinator, not a distributed
// one. The reasoning and its limits are in docs/adr/0012-citus-cdc-outbox.md.
//
// The payload column holds the message already framed in the Confluent protobuf
// wire format, so the Debezium connector can hand the bytes to Kafka untouched
// (ByteArrayConverter) and consumers can read them with a normal
// KafkaProtobufDeserializer. See deploy/compose/conf/connect/README.md.
package outbox

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"

	eventsv1 "pro.bismar/aios/services/gen/bismar/events/v1"
	"pro.bismar/aios/services/pkg/schemaregistry"
)

var tracer = otel.Tracer("pro.bismar/aios/services/pkg/outbox")

// Aggregate types. The value lands in the aggregate_type column and the
// Debezium Outbox Event Router turns it into the topic name
// (route.topic.replacement = bismar.${routedByValue}.events), so these strings
// are part of the topic contract — "orders" here means topic
// bismar.orders.events.
const (
	AggregateOrders = "orders"
	AggregateStock  = "stock"
)

// Event types, carried as the `eventType` header of the Kafka message.
const (
	TypeOrderCreated   = "OrderCreated"
	TypeOrderConfirmed = "OrderConfirmed"
	TypeOrderCancelled = "OrderCancelled"
	TypeStockReserved  = "StockReserved"
)

// Topics that the aggregate types route to. Used to resolve the schema subject.
var topicByAggregate = map[string]string{
	AggregateOrders: "bismar.orders.events",
	AggregateStock:  "bismar.stock.events",
}

// Writer appends events to an outbox table inside a caller-supplied transaction.
type Writer struct {
	table    string
	producer string
	registry Registry
}

// Registry resolves Confluent schema IDs for outbox topics.
type Registry interface {
	SchemaID(ctx context.Context, subject string) (int32, error)
}

// NewWriter creates a writer for one table, e.g. "orders_outbox".
func NewWriter(table, producer string, registry *schemaregistry.Client) *Writer {
	return &Writer{table: table, producer: producer, registry: registry}
}

// NewWriterWithRegistry is the seam used by tests to supply a fake registry.
func NewWriterWithRegistry(table, producer string, registry Registry) *Writer {
	return &Writer{table: table, producer: producer, registry: registry}
}

// Append serialises a protobuf message and inserts it into the outbox.
//
// It must be called with a tx that also carries the business writes — that is
// the whole point. Passing a fresh transaction would silently reintroduce the
// dual-write problem.
func (w *Writer) Append(
	ctx context.Context,
	tx pgx.Tx,
	aggregateType, aggregateID, eventType string,
	msg proto.Message,
) (eventID string, err error) {
	ctx, span := tracer.Start(ctx, "outbox.Append")
	defer span.End()

	topic, ok := topicByAggregate[aggregateType]
	if !ok {
		return "", fmt.Errorf("outbox: unknown aggregate type %q; "+
			"add it to topicByAggregate and to the connector routing", aggregateType)
	}

	eventID = uuid.NewString()
	spanCtx := trace.SpanContextFromContext(ctx)

	// Stamp the envelope so consumers can deduplicate and correlate with traces
	// without reaching back into the database.
	if err := w.stampMeta(msg, eventID, eventType, spanCtx); err != nil {
		return "", err
	}

	schemaID, err := w.registry.SchemaID(ctx, schemaregistry.Subject(topic))
	if err != nil {
		return "", fmt.Errorf("outbox: resolve schema for %s: %w", topic, err)
	}

	payload, err := schemaregistry.Frame(schemaID, msg)
	if err != nil {
		return "", fmt.Errorf("outbox: frame %s: %w", eventType, err)
	}

	traceID := ""
	if spanCtx.IsValid() {
		traceID = spanCtx.TraceID().String()
	}

	//nolint:gosec // the table name is a package constant, never request data
	query := fmt.Sprintf(`
		INSERT INTO %s (event_id, aggregate_type, aggregate_id, event_type, payload, producer, trace_id)
		VALUES ($1, $2, $3, $4, $5, $6, $7)`, w.table)

	if _, err := tx.Exec(ctx, query,
		eventID, aggregateType, aggregateID, eventType, payload, w.producer, traceID,
	); err != nil {
		return "", fmt.Errorf("outbox: insert %s for %s/%s: %w",
			eventType, aggregateType, aggregateID, err)
	}

	span.SetAttributes(
		attributeEventType(eventType),
		attributeAggregateID(aggregateID),
		attributeSchemaID(schemaID),
	)
	return eventID, nil
}

// stampMeta fills the EventMeta field of any supported event message.
//
// Protobuf has no interface for "has a meta field", so the supported event types
// are listed explicitly. A new event type that forgets to appear here fails loudly
// rather than publishing an envelope with an empty event_id.
func (w *Writer) stampMeta(msg proto.Message, eventID, eventType string, sc trace.SpanContext) error {
	meta := &eventsv1.EventMeta{
		EventId:    eventID,
		EventType:  eventType,
		OccurredAt: nowProto(),
		Producer:   w.producer,
	}
	if sc.IsValid() {
		meta.TraceId = sc.TraceID().String()
	}

	switch e := msg.(type) {
	case *eventsv1.OrderCreated:
		e.Meta = meta
	case *eventsv1.OrderConfirmed:
		e.Meta = meta
	case *eventsv1.OrderCancelled:
		e.Meta = meta
	case *eventsv1.StockReserved:
		e.Meta = meta
	default:
		return fmt.Errorf("outbox: event type %T has no EventMeta handling; "+
			"add it to stampMeta", msg)
	}
	return nil
}
