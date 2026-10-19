// Package internal holds the stock service implementation.
package internal

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	eventsv1 "pro.bismar/aios/services/gen/bismar/events/v1"
	"pro.bismar/aios/services/pkg/outbox"
	"pro.bismar/aios/services/pkg/pg"
	"pro.bismar/aios/services/stock-svc/internal/ledger"
)

// ErrInsufficientStock means at least one line could not be reserved.
var ErrInsufficientStock = errors.New("stock: insufficient stock")

// ErrReservationNotFound means the reservation id is unknown.
var ErrReservationNotFound = errors.New("stock: reservation not found")

// Level is the current stock of one SKU in one warehouse.
type Level struct {
	SKU         string
	WarehouseID string
	Quantity    int64
	Reserved    int64
}

// Available is what can still be promised to a customer.
func (l Level) Available() int64 { return l.Quantity - l.Reserved }

// ReserveLine is one requested line.
type ReserveLine struct {
	SKU      string
	Quantity int64
}

// ReserveResult reports the outcome of a reservation attempt.
type ReserveResult struct {
	ReservationID    string
	Reserved         bool
	InsufficientSKUs []string
}

// Store owns stock levels and reservations in Citus.
type Store struct {
	pool   *pg.Pool
	ledger ledger.Ledger
	outbox *outbox.Writer
}

// NewStore builds the store.
func NewStore(pool *pg.Pool, l ledger.Ledger, ob *outbox.Writer) *Store {
	return &Store{pool: pool, ledger: l, outbox: ob}
}

// GetLevels returns stock for the given SKUs.
func (s *Store) GetLevels(ctx context.Context, warehouseID string, skus []string) ([]Level, error) {
	const query = `
		SELECT sku, warehouse_id, quantity, reserved
		FROM stock
		WHERE ($1 = '' OR warehouse_id = $1)
		  AND (cardinality($2::text[]) = 0 OR sku = ANY($2))
		ORDER BY warehouse_id, sku`

	rows, err := s.pool.Query(ctx, query, warehouseID, skus)
	if err != nil {
		return nil, fmt.Errorf("stock: get levels: %w", err)
	}
	defer rows.Close()

	out := make([]Level, 0, len(skus))
	for rows.Next() {
		var l Level
		if err := rows.Scan(&l.SKU, &l.WarehouseID, &l.Quantity, &l.Reserved); err != nil {
			return nil, fmt.Errorf("stock: scan level: %w", err)
		}
		out = append(out, l)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("stock: iterate levels: %w", err)
	}
	return out, nil
}

// Reserve reserves stock for an order.
//
// Correctness notes:
//
//   - Rows are locked with SELECT ... FOR UPDATE in SKU order. Sorting the
//     SKUs before locking is what prevents deadlocks between two orders that
//     overlap on the same items in different sequence.
//   - The whole thing is one transaction, so a partially reserved order cannot
//     be observed: either every line is reserved or none is.
//   - idempotencyKey makes a retried Temporal activity return the original
//     reservation instead of creating a second one.
//   - The StockReserved event goes into the outbox in the same transaction,
//     so the event cannot exist without the reservation, or the reverse.
func (s *Store) Reserve(
	ctx context.Context,
	orderID, warehouseID, idempotencyKey string,
	lines []ReserveLine,
) (ReserveResult, error) {
	if len(lines) == 0 {
		return ReserveResult{}, fmt.Errorf("stock: reserve needs at least one line")
	}

	// Collapse duplicate SKUs and sort: the lock order has to be deterministic.
	wanted := make(map[string]int64, len(lines))
	for _, l := range lines {
		if l.Quantity <= 0 {
			return ReserveResult{}, fmt.Errorf("stock: quantity for %s must be positive", l.SKU)
		}
		wanted[l.SKU] += l.Quantity
	}
	skus := sortedKeys(wanted)

	var result ReserveResult

	err := s.pool.InTx(ctx, func(tx pgx.Tx) error {
		if idempotencyKey != "" {
			existing, err := findReservation(ctx, tx, warehouseID, idempotencyKey)
			switch {
			case err != nil && !errors.Is(err, pgx.ErrNoRows):
				return err
			case err == nil:
				result = ReserveResult{ReservationID: existing, Reserved: true}
				return nil
			}
		}

		const lockQuery = `
			SELECT sku, quantity, reserved
			FROM stock
			WHERE warehouse_id = $1 AND sku = ANY($2)
			ORDER BY sku
			FOR UPDATE`

		rows, err := tx.Query(ctx, lockQuery, warehouseID, skus)
		if err != nil {
			return fmt.Errorf("stock: lock levels: %w", err)
		}

		available := make(map[string]int64, len(skus))
		for rows.Next() {
			var sku string
			var quantity, reserved int64
			if err := rows.Scan(&sku, &quantity, &reserved); err != nil {
				rows.Close()
				return fmt.Errorf("stock: scan locked level: %w", err)
			}
			available[sku] = quantity - reserved
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return fmt.Errorf("stock: iterate locked levels: %w", err)
		}

		var insufficient []string
		for _, sku := range skus {
			if available[sku] < wanted[sku] {
				insufficient = append(insufficient, sku)
			}
		}
		if len(insufficient) > 0 {
			result = ReserveResult{Reserved: false, InsufficientSKUs: insufficient}
			// Not an error: "not enough stock" is a normal business outcome
			// that the workflow has to branch on, not a failure to retry.
			return nil
		}

		reservationID := "RSV-" + uuid.NewString()
		now := time.Now().UTC()

		if err := insertReservation(ctx, tx, reservationID, warehouseID, orderID,
			idempotencyKey, wanted, skus); err != nil {
			return err
		}

		const updateQuery = `
			UPDATE stock
			SET reserved = reserved + data.qty, updated_at = now()
			FROM (SELECT * FROM unnest($2::text[], $3::bigint[]) AS t(sku, qty)) AS data
			WHERE stock.warehouse_id = $1 AND stock.sku = data.sku`

		quantities := make([]int64, len(skus))
		for i, sku := range skus {
			quantities[i] = wanted[sku]
		}
		if _, err := tx.Exec(ctx, updateQuery, warehouseID, skus, quantities); err != nil {
			return fmt.Errorf("stock: update reserved: %w", err)
		}

		movements := make([]ledger.Movement, 0, len(skus))
		eventLines := make([]*eventsv1.StockReservedLine, 0, len(skus))
		for _, sku := range skus {
			movements = append(movements, ledger.Movement{
				MovementID:  uuid.NewString(),
				WarehouseID: warehouseID,
				SKU:         sku,
				Type:        ledger.MovementReserve,
				Quantity:    -wanted[sku],
				OrderID:     orderID,
				OccurredAt:  now,
			})
			eventLines = append(eventLines, &eventsv1.StockReservedLine{
				Sku:            sku,
				Quantity:       wanted[sku],
				AvailableAfter: available[sku] - wanted[sku],
			})
		}

		// The journal may live in YDB, outside this transaction. That is an
		// accepted asymmetry: the journal is an audit trail, and the source of
		// truth for availability is the `stock` row updated above. The
		// reservation itself stays transactional.
		if err := s.ledger.Append(ctx, movements...); err != nil {
			return err
		}

		if _, err := s.outbox.Append(ctx, tx,
			outbox.AggregateStock, orderID, outbox.TypeStockReserved,
			&eventsv1.StockReserved{
				ReservationId: reservationID,
				OrderId:       orderID,
				WarehouseId:   warehouseID,
				Lines:         eventLines,
			}); err != nil {
			return err
		}

		result = ReserveResult{ReservationID: reservationID, Reserved: true}
		return nil
	})

	return result, err
}

// Release returns reserved stock. Idempotent: releasing an already released
// reservation is a no-op, because a compensating Temporal activity can run
// more than once.
func (s *Store) Release(ctx context.Context, reservationID string) (bool, error) {
	released := false

	err := s.pool.InTx(ctx, func(tx pgx.Tx) error {
		const claimQuery = `
			UPDATE stock_reservations
			SET status = 'RELEASED'
			WHERE reservation_id = $1 AND status = 'ACTIVE'
			RETURNING warehouse_id, order_id`

		var warehouseID, orderID string
		err := tx.QueryRow(ctx, claimQuery, reservationID).Scan(&warehouseID, &orderID)
		if errors.Is(err, pgx.ErrNoRows) {
			// Either unknown or already released. Distinguish, because an
			// unknown id usually means a bug in the caller.
			const existsQuery = `SELECT 1 FROM stock_reservations WHERE reservation_id = $1`
			var dummy int
			if err := tx.QueryRow(ctx, existsQuery, reservationID).Scan(&dummy); err != nil {
				if errors.Is(err, pgx.ErrNoRows) {
					return fmt.Errorf("%w: %s", ErrReservationNotFound, reservationID)
				}
				return fmt.Errorf("stock: check reservation %s: %w", reservationID, err)
			}
			return nil
		}
		if err != nil {
			return fmt.Errorf("stock: claim reservation %s: %w", reservationID, err)
		}

		const linesQuery = `
			SELECT sku, quantity FROM stock_reservation_lines
			WHERE warehouse_id = $1 AND reservation_id = $2
			ORDER BY sku`

		rows, err := tx.Query(ctx, linesQuery, warehouseID, reservationID)
		if err != nil {
			return fmt.Errorf("stock: read reservation lines: %w", err)
		}

		var skus []string
		var quantities []int64
		for rows.Next() {
			var sku string
			var qty int64
			if err := rows.Scan(&sku, &qty); err != nil {
				rows.Close()
				return fmt.Errorf("stock: scan reservation line: %w", err)
			}
			skus = append(skus, sku)
			quantities = append(quantities, qty)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return fmt.Errorf("stock: iterate reservation lines: %w", err)
		}

		const updateQuery = `
			UPDATE stock
			SET reserved = greatest(reserved - data.qty, 0), updated_at = now()
			FROM (SELECT * FROM unnest($2::text[], $3::bigint[]) AS t(sku, qty)) AS data
			WHERE stock.warehouse_id = $1 AND stock.sku = data.sku`

		if _, err := tx.Exec(ctx, updateQuery, warehouseID, skus, quantities); err != nil {
			return fmt.Errorf("stock: release reserved: %w", err)
		}

		now := time.Now().UTC()
		movements := make([]ledger.Movement, 0, len(skus))
		for i, sku := range skus {
			movements = append(movements, ledger.Movement{
				MovementID:  uuid.NewString(),
				WarehouseID: warehouseID,
				SKU:         sku,
				Type:        ledger.MovementRelease,
				Quantity:    quantities[i],
				OrderID:     orderID,
				OccurredAt:  now,
			})
		}
		if err := s.ledger.Append(ctx, movements...); err != nil {
			return err
		}

		released = true
		return nil
	})

	return released, err
}

// ListMovements reads the journal.
func (s *Store) ListMovements(ctx context.Context, q ledger.Query) ([]ledger.Movement, error) {
	return s.ledger.List(ctx, q)
}

func insertReservation(
	ctx context.Context,
	tx pgx.Tx,
	reservationID, warehouseID, orderID, idempotencyKey string,
	wanted map[string]int64,
	skus []string,
) error {
	const headerQuery = `
		INSERT INTO stock_reservations
			(reservation_id, warehouse_id, order_id, status, idempotency_key)
		VALUES ($1, $2, $3, 'ACTIVE', nullif($4, ''))`

	if _, err := tx.Exec(ctx, headerQuery,
		reservationID, warehouseID, orderID, idempotencyKey); err != nil {
		return fmt.Errorf("stock: insert reservation: %w", err)
	}

	const linesQuery = `
		INSERT INTO stock_reservation_lines (reservation_id, warehouse_id, sku, quantity)
		SELECT $1, $2, * FROM unnest($3::text[], $4::bigint[])`

	quantities := make([]int64, len(skus))
	for i, sku := range skus {
		quantities[i] = wanted[sku]
	}
	if _, err := tx.Exec(ctx, linesQuery,
		reservationID, warehouseID, skus, quantities); err != nil {
		return fmt.Errorf("stock: insert reservation lines: %w", err)
	}
	return nil
}

func findReservation(ctx context.Context, tx pgx.Tx, warehouseID, idempotencyKey string) (string, error) {
	const query = `
		SELECT reservation_id FROM stock_reservations
		WHERE warehouse_id = $1 AND idempotency_key = $2`

	var id string
	if err := tx.QueryRow(ctx, query, warehouseID, idempotencyKey).Scan(&id); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return "", err
		}
		return "", fmt.Errorf("stock: look up reservation by idempotency key: %w", err)
	}
	return id, nil
}
