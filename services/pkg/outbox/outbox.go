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
)

var tracer = otel.Tracer("pro.bismar/aios/services/pkg/outbox")

// Aggregate types, used by the Debezium Outbox Event Router to choose a topic.
const (
	AggregateOrder = "order"
	AggregateStock = "stock"
)

// Event types, carried as the `type` header of the Kafka message.
const (
	TypeOrderCreated   = "OrderCreated"
	TypeOrderConfirmed = "OrderConfirmed"
	TypeOrderCancelled = "OrderCancelled"
	TypeStockReserved  = "StockReserved"
)

// Writer appends events to the outbox table inside a caller-supplied transaction.
type Writer struct {
	table    string
	producer string
}

// NewWriter creates a writer for one table, e.g. "orders_outbox".
func NewWriter(table, producer string) *Writer {
	return &Writer{table: table, producer: producer}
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

	eventID = uuid.NewString()

	// Stamp the envelope so consumers can deduplicate and correlate with traces
	// without reaching back into the database.
	if err := w.stampMeta(msg, eventID, eventType, trace.SpanContextFromContext(ctx)); err != nil {
		return "", err
	}

	payload, err := proto.Marshal(msg)
	if err != nil {
		return "", fmt.Errorf("outbox: marshal %s: %w", eventType, err)
	}

	//nolint:gosec // table name comes from code, never from a request
	query := fmt.Sprintf(`
		INSERT INTO %s (event_id, aggregate_type, aggregate_id, event_type, payload, producer, trace_id)
		VALUES ($1, $2, $3, $4, $5, $6, $7)`, w.table)

	traceID := ""
	if sc := trace.SpanContextFromContext(ctx); sc.IsValid() {
		traceID = sc.TraceID().String()
	}

	if _, err := tx.Exec(ctx, query,
		eventID, aggregateType, aggregateID, eventType, payload, w.producer, traceID,
	); err != nil {
		return "", fmt.Errorf("outbox: insert %s for %s/%s: %w",
			eventType, aggregateType, aggregateID, err)
	}

	span.SetAttributes(
		attributeEventType(eventType),
		attributeAggregateID(aggregateID),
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
