// Package internal holds the orders service implementation.
package internal

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	commonv1 "pro.bismar/aios/services/gen/bismar/common/v1"
	eventsv1 "pro.bismar/aios/services/gen/bismar/events/v1"
	"pro.bismar/aios/services/pkg/outbox"
	"pro.bismar/aios/services/pkg/pg"
)

// Order statuses, mirroring the CHECK constraint in migration 00002.
const (
	StatusNew               = "NEW"
	StatusReserved          = "RESERVED"
	StatusAwaitingApproval  = "AWAITING_APPROVAL"
	StatusConfirmed         = "CONFIRMED"
	StatusShipped           = "SHIPPED"
	StatusCancelled         = "CANCELLED"
	currencyRUB             = "RUB"
	defaultOrderPageSize    = 50
	maxOrderPageSize        = 200
	maxOrderLinesPerRequest = 500
)

// ErrNotFound means the order does not exist or is not visible to the caller.
var ErrNotFound = errors.New("orders: order not found")

// ErrCustomerNotFound means the customer id is unknown.
var ErrCustomerNotFound = errors.New("orders: customer not found")

// Item is one order line.
type Item struct {
	LineNo     int32
	SKU        string
	Category   string
	Quantity   int64
	PriceMinor int64
	CostMinor  int64
}

// Order is the storage representation.
type Order struct {
	OrderID     string
	CustomerID  string
	ManagerID   string
	Region      string
	WarehouseID string
	Status      string
	TotalMinor  int64
	WorkflowID  string
	CreatedAt   time.Time
	UpdatedAt   time.Time
	Items       []Item
}

// Customer is the subset of customer data an order needs.
type Customer struct {
	CustomerID string
	Name       string
	ManagerID  string
	Region     string
	DiscountBP int32
}

// Store owns orders in Citus.
//
// `orders` and `order_items` are distributed by customer_id and co-located with
// `customers`, so reading an order with its lines and its customer is a
// single-shard query. Every method therefore takes customer_id where it can.
type Store struct {
	pool   *pg.Pool
	outbox *outbox.Writer
}

// NewStore builds the store.
func NewStore(pool *pg.Pool, ob *outbox.Writer) *Store {
	return &Store{pool: pool, outbox: ob}
}

// GetCustomer reads a customer.
func (s *Store) GetCustomer(ctx context.Context, customerID string) (Customer, error) {
	const query = `
		SELECT customer_id, name, manager_id, region, discount_bp
		FROM customers
		WHERE customer_id = $1 AND is_active`

	var c Customer
	err := s.pool.QueryRow(ctx, query, customerID).Scan(
		&c.CustomerID, &c.Name, &c.ManagerID, &c.Region, &c.DiscountBP)
	if errors.Is(err, pgx.ErrNoRows) {
		return Customer{}, fmt.Errorf("%w: %s", ErrCustomerNotFound, customerID)
	}
	if err != nil {
		return Customer{}, fmt.Errorf("orders: get customer %s: %w", customerID, err)
	}
	return c, nil
}

// CreateOrder writes the order, its lines and the OrderCreated event in one
// transaction.
//
// This is the core of the whole platform's delivery guarantee: the event lands
// in orders_outbox inside the same distributed transaction as the order rows,
// so there is exactly one commit. If the service dies right after it, Debezium
// still publishes the event from the WAL — nothing is lost and nothing is
// invented. See docs/adr/0012-citus-cdc-outbox.md.
func (s *Store) CreateOrder(ctx context.Context, o *Order, idempotencyKey string) (created bool, err error) {
	err = s.pool.InTx(ctx, func(tx pgx.Tx) error {
		if idempotencyKey != "" {
			existing, err := findByIdempotencyKey(ctx, tx, o.CustomerID, idempotencyKey)
			switch {
			case err == nil:
				// Return the order that was created the first time; a retried
				// form submission must not produce a second order.
				*o = existing
				created = false
				return nil
			case !errors.Is(err, pgx.ErrNoRows):
				return err
			}
		}

		const insertOrder = `
			INSERT INTO orders
				(order_id, customer_id, manager_id, region, warehouse_id,
				 status, total_minor, workflow_id, idempotency_key)
			VALUES ($1, $2, $3, $4, $5, $6, $7, nullif($8, ''), nullif($9, ''))
			RETURNING created_at, updated_at`

		if err := tx.QueryRow(ctx, insertOrder,
			o.OrderID, o.CustomerID, o.ManagerID, o.Region, o.WarehouseID,
			o.Status, o.TotalMinor, o.WorkflowID, idempotencyKey,
		).Scan(&o.CreatedAt, &o.UpdatedAt); err != nil {
			return fmt.Errorf("orders: insert order %s: %w", o.OrderID, err)
		}

		if err := insertItems(ctx, tx, o); err != nil {
			return err
		}

		eventItems := make([]*eventsv1.OrderEventItem, 0, len(o.Items))
		for _, it := range o.Items {
			eventItems = append(eventItems, &eventsv1.OrderEventItem{
				Sku:      it.SKU,
				Category: it.Category,
				Quantity: it.Quantity,
				Price:    &commonv1.Money{AmountMinor: it.PriceMinor, CurrencyCode: currencyRUB},
				Cost:     &commonv1.Money{AmountMinor: it.CostMinor, CurrencyCode: currencyRUB},
			})
		}

		if _, err := s.outbox.Append(ctx, tx,
			outbox.AggregateOrders, o.OrderID, outbox.TypeOrderCreated,
			&eventsv1.OrderCreated{
				OrderId:     o.OrderID,
				CustomerId:  o.CustomerID,
				ManagerId:   o.ManagerID,
				Region:      o.Region,
				WarehouseId: o.WarehouseID,
				Total:       &commonv1.Money{AmountMinor: o.TotalMinor, CurrencyCode: currencyRUB},
				Items:       eventItems,
			}); err != nil {
			return err
		}

		created = true
		return nil
	})

	return created, err
}

// SetStatus moves an order to a new status.
func (s *Store) SetStatus(ctx context.Context, customerID, orderID, status string) error {
	const query = `
		UPDATE orders
		SET status = $3, updated_at = now()
		WHERE customer_id = $1 AND order_id = $2`

	tag, err := s.pool.Exec(ctx, query, customerID, orderID, status)
	if err != nil {
		return fmt.Errorf("orders: set status of %s to %s: %w", orderID, status, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("%w: %s", ErrNotFound, orderID)
	}
	return nil
}

// Confirm marks an order confirmed and emits OrderConfirmed through the outbox.
// Called by the Temporal activity after the reservation and, for large orders,
// after a human approval.
func (s *Store) Confirm(ctx context.Context, customerID, orderID, approvedBy string) (Order, error) {
	var out Order

	err := s.pool.InTx(ctx, func(tx pgx.Tx) error {
		const query = `
			UPDATE orders
			SET status = $3, updated_at = now()
			WHERE customer_id = $1 AND order_id = $2
			RETURNING order_id, customer_id, manager_id, region, warehouse_id,
			          status, total_minor, coalesce(workflow_id, ''), created_at, updated_at`

		err := tx.QueryRow(ctx, query, customerID, orderID, StatusConfirmed).Scan(
			&out.OrderID, &out.CustomerID, &out.ManagerID, &out.Region, &out.WarehouseID,
			&out.Status, &out.TotalMinor, &out.WorkflowID, &out.CreatedAt, &out.UpdatedAt)
		if errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("%w: %s", ErrNotFound, orderID)
		}
		if err != nil {
			return fmt.Errorf("orders: confirm %s: %w", orderID, err)
		}

		if _, err := s.outbox.Append(ctx, tx,
			outbox.AggregateOrders, orderID, outbox.TypeOrderConfirmed,
			&eventsv1.OrderConfirmed{
				OrderId:    out.OrderID,
				CustomerId: out.CustomerID,
				ApprovedBy: approvedBy,
				Total:      &commonv1.Money{AmountMinor: out.TotalMinor, CurrencyCode: currencyRUB},
			}); err != nil {
			return err
		}
		return nil
	})

	return out, err
}

// Cancel marks an order cancelled and emits OrderCancelled.
func (s *Store) Cancel(ctx context.Context, customerID, orderID, reason string) error {
	return s.pool.InTx(ctx, func(tx pgx.Tx) error {
		const query = `
			UPDATE orders
			SET status = $3, updated_at = now()
			WHERE customer_id = $1 AND order_id = $2
			RETURNING order_id`

		var id string
		err := tx.QueryRow(ctx, query, customerID, orderID, StatusCancelled).Scan(&id)
		if errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("%w: %s", ErrNotFound, orderID)
		}
		if err != nil {
			return fmt.Errorf("orders: cancel %s: %w", orderID, err)
		}

		_, err = s.outbox.Append(ctx, tx,
			outbox.AggregateOrders, orderID, outbox.TypeOrderCancelled,
			&eventsv1.OrderCancelled{
				OrderId:    orderID,
				CustomerId: customerID,
				Reason:     reason,
			})
		return err
	})
}

// GetOrder reads one order with its lines.
//
// customerID may be empty, which turns the query into a cross-shard scan. That
// is accepted for the single-order read path (the web UI and Temporal
// activities always know the customer; only admin lookups do not).
func (s *Store) GetOrder(ctx context.Context, customerID, orderID string) (Order, error) {
	const query = `
		SELECT order_id, customer_id, manager_id, region, warehouse_id, status,
		       total_minor, coalesce(workflow_id, ''), created_at, updated_at
		FROM orders
		WHERE order_id = $1 AND ($2 = '' OR customer_id = $2)`

	var o Order
	err := s.pool.QueryRow(ctx, query, orderID, customerID).Scan(
		&o.OrderID, &o.CustomerID, &o.ManagerID, &o.Region, &o.WarehouseID,
		&o.Status, &o.TotalMinor, &o.WorkflowID, &o.CreatedAt, &o.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return Order{}, fmt.Errorf("%w: %s", ErrNotFound, orderID)
	}
	if err != nil {
		return Order{}, fmt.Errorf("orders: get order %s: %w", orderID, err)
	}

	items, err := s.loadItems(ctx, o.CustomerID, o.OrderID)
	if err != nil {
		return Order{}, err
	}
	o.Items = items
	return o, nil
}

// ListFilter describes an order listing request.
type ListFilter struct {
	CustomerID string
	Status     string
	// ManagerID and Region implement row-level security at the data layer.
	// Cube enforces the same rule for metrics; this is the equivalent for the
	// operational list, so a sales manager cannot page through other managers'
	// orders by guessing a cursor.
	ManagerID string
	Region    string
	Limit     int
	Cursor    string
}

// ListOrders returns a page of orders, newest first.
func (s *Store) ListOrders(ctx context.Context, f ListFilter) ([]Order, error) {
	if f.Limit <= 0 || f.Limit > maxOrderPageSize {
		f.Limit = defaultOrderPageSize
	}

	const query = `
		SELECT order_id, customer_id, manager_id, region, warehouse_id, status,
		       total_minor, coalesce(workflow_id, ''), created_at, updated_at
		FROM orders
		WHERE ($1 = '' OR customer_id = $1)
		  AND ($2 = '' OR status = $2)
		  AND ($3 = '' OR manager_id = $3)
		  AND ($4 = '' OR region = $4)
		  AND ($5 = '' OR order_id < $5)
		ORDER BY created_at DESC, order_id DESC
		LIMIT $6`

	rows, err := s.pool.Query(ctx, query,
		f.CustomerID, f.Status, f.ManagerID, f.Region, f.Cursor, f.Limit)
	if err != nil {
		return nil, fmt.Errorf("orders: list orders: %w", err)
	}
	defer rows.Close()

	out := make([]Order, 0, f.Limit)
	for rows.Next() {
		var o Order
		if err := rows.Scan(&o.OrderID, &o.CustomerID, &o.ManagerID, &o.Region,
			&o.WarehouseID, &o.Status, &o.TotalMinor, &o.WorkflowID,
			&o.CreatedAt, &o.UpdatedAt); err != nil {
			return nil, fmt.Errorf("orders: scan order: %w", err)
		}
		out = append(out, o)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("orders: iterate orders: %w", err)
	}
	return out, nil
}

func (s *Store) loadItems(ctx context.Context, customerID, orderID string) ([]Item, error) {
	const query = `
		SELECT oi.line_no, oi.sku, p.category, oi.quantity, oi.price_minor, oi.cost_minor
		FROM order_items oi
		JOIN products p ON p.sku = oi.sku
		WHERE oi.customer_id = $1 AND oi.order_id = $2
		ORDER BY oi.line_no`

	rows, err := s.pool.Query(ctx, query, customerID, orderID)
	if err != nil {
		return nil, fmt.Errorf("orders: load items of %s: %w", orderID, err)
	}
	defer rows.Close()

	var out []Item
	for rows.Next() {
		var it Item
		if err := rows.Scan(&it.LineNo, &it.SKU, &it.Category, &it.Quantity,
			&it.PriceMinor, &it.CostMinor); err != nil {
			return nil, fmt.Errorf("orders: scan item: %w", err)
		}
		out = append(out, it)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("orders: iterate items: %w", err)
	}
	return out, nil
}

func insertItems(ctx context.Context, tx pgx.Tx, o *Order) error {
	const query = `
		INSERT INTO order_items
			(order_id, customer_id, line_no, sku, quantity, price_minor, cost_minor)
		SELECT $1, $2, * FROM unnest(
			$3::int[], $4::text[], $5::bigint[], $6::bigint[], $7::bigint[]
		)`

	n := len(o.Items)
	lineNos := make([]int32, n)
	skus := make([]string, n)
	quantities := make([]int64, n)
	prices := make([]int64, n)
	costs := make([]int64, n)

	for i, it := range o.Items {
		lineNos[i] = it.LineNo
		skus[i] = it.SKU
		quantities[i] = it.Quantity
		prices[i] = it.PriceMinor
		costs[i] = it.CostMinor
	}

	if _, err := tx.Exec(ctx, query,
		o.OrderID, o.CustomerID, lineNos, skus, quantities, prices, costs,
	); err != nil {
		return fmt.Errorf("orders: insert %d items for %s: %w", n, o.OrderID, err)
	}
	return nil
}

func findByIdempotencyKey(ctx context.Context, tx pgx.Tx, customerID, key string) (Order, error) {
	const query = `
		SELECT order_id, customer_id, manager_id, region, warehouse_id, status,
		       total_minor, coalesce(workflow_id, ''), created_at, updated_at
		FROM orders
		WHERE customer_id = $1 AND idempotency_key = $2`

	var o Order
	err := tx.QueryRow(ctx, query, customerID, key).Scan(
		&o.OrderID, &o.CustomerID, &o.ManagerID, &o.Region, &o.WarehouseID,
		&o.Status, &o.TotalMinor, &o.WorkflowID, &o.CreatedAt, &o.UpdatedAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Order{}, err
		}
		return Order{}, fmt.Errorf("orders: look up by idempotency key: %w", err)
	}
	return o, nil
}
