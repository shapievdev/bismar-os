package ledger

import (
	"context"
	"fmt"

	"pro.bismar/aios/services/pkg/pg"
)

// Postgres stores the journal in the Citus table stock_ledger, distributed by
// warehouse_id and co-located with `stock`, so appending a movement and
// updating the level touch the same shard.
type Postgres struct {
	pool *pg.Pool
}

// NewPostgres wraps an existing pool. The pool is owned by the caller: the
// service shares one pool between the levels store and the journal, which is
// what keeps the reserve operation inside a single transaction.
func NewPostgres(pool *pg.Pool) *Postgres {
	return &Postgres{pool: pool}
}

// Backend implements Ledger.
func (p *Postgres) Backend() string { return "postgres" }

// Append writes movements in one statement.
//
// ON CONFLICT DO NOTHING on the primary key (warehouse_id, movement_id) is what
// makes a retried Temporal activity safe: the second attempt inserts nothing
// instead of doubling the movement.
func (p *Postgres) Append(ctx context.Context, movements ...Movement) error {
	if len(movements) == 0 {
		return nil
	}
	for _, m := range movements {
		if err := m.Validate(); err != nil {
			return err
		}
	}

	const query = `
		INSERT INTO stock_ledger
			(movement_id, warehouse_id, sku, movement_type, quantity, order_id, occurred_at)
		SELECT * FROM unnest(
			$1::text[], $2::text[], $3::text[], $4::text[], $5::bigint[], $6::text[], $7::timestamptz[]
		)
		ON CONFLICT (warehouse_id, movement_id) DO NOTHING`

	n := len(movements)
	ids := make([]string, n)
	warehouses := make([]string, n)
	skus := make([]string, n)
	types := make([]string, n)
	quantities := make([]int64, n)
	orders := make([]*string, n)
	occurred := make([]any, n)

	for i, m := range movements {
		ids[i] = m.MovementID
		warehouses[i] = m.WarehouseID
		skus[i] = m.SKU
		types[i] = string(m.Type)
		quantities[i] = m.Quantity
		if m.OrderID != "" {
			orderID := m.OrderID
			orders[i] = &orderID
		}
		occurred[i] = m.OccurredAt
	}

	if _, err := p.pool.Exec(ctx, query,
		ids, warehouses, skus, types, quantities, orders, occurred,
	); err != nil {
		return fmt.Errorf("ledger(postgres): append %d movements: %w", n, err)
	}
	return nil
}

// List returns movements newest first.
func (p *Postgres) List(ctx context.Context, q Query) ([]Movement, error) {
	if q.Limit <= 0 || q.Limit > 1000 {
		q.Limit = 100
	}

	const query = `
		SELECT movement_id, warehouse_id, sku, movement_type, quantity,
		       coalesce(order_id, ''), occurred_at
		FROM stock_ledger
		WHERE ($1 = '' OR sku = $1)
		  AND ($2 = '' OR warehouse_id = $2)
		ORDER BY occurred_at DESC, movement_id DESC
		LIMIT $3`

	rows, err := p.pool.Query(ctx, query, q.SKU, q.WarehouseID, q.Limit)
	if err != nil {
		return nil, fmt.Errorf("ledger(postgres): list movements: %w", err)
	}
	defer rows.Close()

	out := make([]Movement, 0, q.Limit)
	for rows.Next() {
		var m Movement
		var movementType string
		if err := rows.Scan(&m.MovementID, &m.WarehouseID, &m.SKU, &movementType,
			&m.Quantity, &m.OrderID, &m.OccurredAt); err != nil {
			return nil, fmt.Errorf("ledger(postgres): scan movement: %w", err)
		}
		m.Type = MovementType(movementType)
		out = append(out, m)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("ledger(postgres): iterate movements: %w", err)
	}
	return out, nil
}

// Ping implements Ledger.
func (p *Postgres) Ping(ctx context.Context) error { return p.pool.Ping(ctx) }

// Close implements Ledger. The pool belongs to the service, so closing the
// journal must not close it.
func (p *Postgres) Close() error { return nil }
