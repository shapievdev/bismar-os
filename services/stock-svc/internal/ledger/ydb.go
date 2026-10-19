package ledger

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	ydb "github.com/ydb-platform/ydb-go-sdk/v3"
	"github.com/ydb-platform/ydb-go-sdk/v3/query"
	"github.com/ydb-platform/ydb-go-sdk/v3/types"
)

// YDBConfig describes the connection.
type YDBConfig struct {
	// Endpoint is a grpc:// or grpcs:// URL, e.g. grpc://ydb:2136.
	Endpoint string
	// Database is the YDB database path, /local for local-ydb.
	Database string
}

// YDB stores the movement journal in YDB.
//
// Why YDB for this table specifically: the journal is append-only with a high
// write rate and is read as "the last N movements for a SKU". The primary key
// (sku, occurred_at DESC, movement_id) makes that read a single range scan,
// and YDB partitions the table by the key automatically as it grows — no
// resharding step, unlike the Citus table it replaces.
type YDB struct {
	driver *ydb.Driver
	log    *slog.Logger
}

// NewYDB connects and creates the table if it does not exist.
func NewYDB(ctx context.Context, cfg YDBConfig, log *slog.Logger) (*YDB, error) {
	dsn := fmt.Sprintf("%s%s", cfg.Endpoint, cfg.Database)

	connectCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()

	driver, err := ydb.Open(connectCtx, dsn)
	if err != nil {
		return nil, fmt.Errorf("ledger(ydb): open %s: %w", dsn, err)
	}

	l := &YDB{driver: driver, log: log}
	if err := l.ensureTable(ctx); err != nil {
		_ = driver.Close(ctx)
		return nil, err
	}
	return l, nil
}

// Backend implements Ledger.
func (y *YDB) Backend() string { return "ydb" }

// ensureTable creates the journal table.
//
// The schema is owned here rather than by goose: goose drives PostgreSQL, and
// YQL DDL is a different dialect. Keeping it next to the implementation means
// the `ydb` profile is self-contained.
func (y *YDB) ensureTable(ctx context.Context) error {
	const ddl = `
		CREATE TABLE IF NOT EXISTS stock_ledger (
			sku            Utf8 NOT NULL,
			occurred_at    Timestamp NOT NULL,
			movement_id    Utf8 NOT NULL,
			warehouse_id   Utf8 NOT NULL,
			movement_type  Utf8 NOT NULL,
			quantity       Int64 NOT NULL,
			order_id       Utf8,
			PRIMARY KEY (sku, occurred_at, movement_id)
		)
		WITH (
			AUTO_PARTITIONING_BY_SIZE = ENABLED,
			AUTO_PARTITIONING_BY_LOAD = ENABLED,
			AUTO_PARTITIONING_PARTITION_SIZE_MB = 256
		)`

	ddlCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	if err := y.driver.Query().Exec(ddlCtx, ddl); err != nil {
		return fmt.Errorf("ledger(ydb): create table stock_ledger: %w", err)
	}
	return nil
}

// Append writes movements.
//
// UPSERT is used rather than INSERT: it is idempotent on the primary key, which
// gives the same retry safety as ON CONFLICT DO NOTHING in the Postgres
// implementation. A retried Temporal activity cannot double-count stock.
func (y *YDB) Append(ctx context.Context, movements ...Movement) error {
	if len(movements) == 0 {
		return nil
	}
	for _, m := range movements {
		if err := m.Validate(); err != nil {
			return err
		}
	}

	const sql = `
		DECLARE $batch AS List<Struct<
			sku: Utf8,
			occurred_at: Timestamp,
			movement_id: Utf8,
			warehouse_id: Utf8,
			movement_type: Utf8,
			quantity: Int64,
			order_id: Optional<Utf8>
		>>;

		UPSERT INTO stock_ledger
			(sku, occurred_at, movement_id, warehouse_id, movement_type, quantity, order_id)
		SELECT sku, occurred_at, movement_id, warehouse_id, movement_type, quantity, order_id
		FROM AS_TABLE($batch);`

	// One UPSERT with a List<Struct<...>> instead of a statement per movement:
	// reserving a 50-line order becomes one round trip, not fifty.
	items := make([]types.Value, 0, len(movements))
	for _, m := range movements {
		var orderID *string
		if m.OrderID != "" {
			id := m.OrderID
			orderID = &id
		}
		items = append(items, types.StructValue(
			types.StructFieldValue("sku", types.TextValue(m.SKU)),
			types.StructFieldValue("occurred_at", types.TimestampValueFromTime(m.OccurredAt)),
			types.StructFieldValue("movement_id", types.TextValue(m.MovementID)),
			types.StructFieldValue("warehouse_id", types.TextValue(m.WarehouseID)),
			types.StructFieldValue("movement_type", types.TextValue(string(m.Type))),
			types.StructFieldValue("quantity", types.Int64Value(m.Quantity)),
			types.StructFieldValue("order_id", types.NullableTextValue(orderID)),
		))
	}
	params := ydb.ParamsBuilder().
		Param("$batch").Any(types.ListValue(items...)).
		Build()

	err := y.driver.Query().Do(ctx, func(ctx context.Context, s query.Session) error {
		return s.Exec(ctx, sql, query.WithParameters(params))
	}, query.WithIdempotent())
	if err != nil {
		return fmt.Errorf("ledger(ydb): append %d movements: %w", len(movements), err)
	}
	return nil
}

// List returns movements newest first.
func (y *YDB) List(ctx context.Context, q Query) ([]Movement, error) {
	if q.Limit <= 0 || q.Limit > 1000 {
		q.Limit = 100
	}

	const sql = `
		DECLARE $sku AS Utf8;
		DECLARE $warehouse_id AS Utf8;
		DECLARE $limit AS Uint64;

		SELECT movement_id, warehouse_id, sku, movement_type, quantity,
		       order_id, occurred_at
		FROM stock_ledger
		WHERE ($sku = "" OR sku = $sku)
		  AND ($warehouse_id = "" OR warehouse_id = $warehouse_id)
		ORDER BY sku, occurred_at DESC, movement_id DESC
		LIMIT $limit;`

	params := ydb.ParamsBuilder().
		Param("$sku").Text(q.SKU).
		Param("$warehouse_id").Text(q.WarehouseID).
		Param("$limit").Uint64(uint64(q.Limit)).
		Build()

	out := make([]Movement, 0, q.Limit)

	err := y.driver.Query().Do(ctx, func(ctx context.Context, s query.Session) error {
		// Reset on retry: a retried read must not append to a partially filled
		// slice from the previous attempt.
		out = out[:0]

		rs, err := s.QueryResultSet(ctx, sql, query.WithParameters(params))
		if err != nil {
			return err
		}
		defer func() { _ = rs.Close(ctx) }()

		for {
			row, err := rs.NextRow(ctx)
			if errors.Is(err, context.Canceled) {
				return err
			}
			if err != nil {
				break
			}

			var (
				m            Movement
				movementType string
				orderID      *string
			)
			if err := row.Scan(&m.MovementID, &m.WarehouseID, &m.SKU,
				&movementType, &m.Quantity, &orderID, &m.OccurredAt); err != nil {
				return fmt.Errorf("scan movement: %w", err)
			}
			m.Type = MovementType(movementType)
			if orderID != nil {
				m.OrderID = *orderID
			}
			out = append(out, m)
		}
		return nil
	}, query.WithIdempotent())
	if err != nil {
		return nil, fmt.Errorf("ledger(ydb): list movements: %w", err)
	}
	return out, nil
}

// Ping implements Ledger.
func (y *YDB) Ping(ctx context.Context) error {
	if _, err := y.driver.Discovery().Discover(ctx); err != nil {
		return fmt.Errorf("ledger(ydb): discover: %w", err)
	}
	return nil
}

// Close implements Ledger.
func (y *YDB) Close() error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := y.driver.Close(ctx); err != nil {
		return fmt.Errorf("ledger(ydb): close: %w", err)
	}
	return nil
}
