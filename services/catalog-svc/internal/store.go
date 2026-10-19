// Package internal holds the catalog service implementation.
package internal

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"pro.bismar/aios/services/pkg/pg"
)

// ErrNotFound is returned when a SKU does not exist.
var ErrNotFound = errors.New("catalog: product not found")

// Product is the storage representation. Money is kept in minor units
// (kopecks) all the way through: the same integer travels from Postgres to
// protobuf to ClickHouse, so no two layers can round differently.
type Product struct {
	SKU        string `json:"sku"`
	Name       string `json:"name"`
	Category   string `json:"category"`
	PriceMinor int64  `json:"price_minor"`
	CostMinor  int64  `json:"cost_minor"`
	Unit       string `json:"unit"`
	IsActive   bool   `json:"is_active"`
}

// Store reads products from Citus. `products` is a reference table, so these
// queries run locally on whichever node serves them.
type Store struct {
	pool *pg.Pool
}

// NewStore creates the store.
func NewStore(pool *pg.Pool) *Store { return &Store{pool: pool} }

// GetProduct returns one product by SKU.
func (s *Store) GetProduct(ctx context.Context, sku string) (Product, error) {
	const query = `
		SELECT sku, name, category, price_minor, cost_minor, unit, is_active
		FROM products
		WHERE sku = $1`

	var p Product
	err := s.pool.QueryRow(ctx, query, sku).Scan(
		&p.SKU, &p.Name, &p.Category, &p.PriceMinor, &p.CostMinor, &p.Unit, &p.IsActive)
	if errors.Is(err, pgx.ErrNoRows) {
		return Product{}, fmt.Errorf("%w: %s", ErrNotFound, sku)
	}
	if err != nil {
		return Product{}, fmt.Errorf("catalog: get product %s: %w", sku, err)
	}
	return p, nil
}

// GetProducts returns several products in one round trip. Used by orders-svc
// when pricing an order: one query for the whole basket instead of N.
func (s *Store) GetProducts(ctx context.Context, skus []string) (map[string]Product, error) {
	if len(skus) == 0 {
		return map[string]Product{}, nil
	}

	const query = `
		SELECT sku, name, category, price_minor, cost_minor, unit, is_active
		FROM products
		WHERE sku = ANY($1)`

	rows, err := s.pool.Query(ctx, query, skus)
	if err != nil {
		return nil, fmt.Errorf("catalog: get products: %w", err)
	}
	defer rows.Close()

	out := make(map[string]Product, len(skus))
	for rows.Next() {
		var p Product
		if err := rows.Scan(&p.SKU, &p.Name, &p.Category, &p.PriceMinor,
			&p.CostMinor, &p.Unit, &p.IsActive); err != nil {
			return nil, fmt.Errorf("catalog: scan product: %w", err)
		}
		out[p.SKU] = p
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("catalog: iterate products: %w", err)
	}
	return out, nil
}

// ListFilter describes a catalog listing request.
type ListFilter struct {
	Category  string
	NameQuery string
	Limit     int
	// Cursor is the last SKU of the previous page. Keyset pagination rather
	// than OFFSET: the catalog is read constantly and OFFSET on a reference
	// table still scans everything before the window.
	Cursor string
}

// ListProducts returns one page of active products ordered by SKU.
func (s *Store) ListProducts(ctx context.Context, f ListFilter) ([]Product, error) {
	if f.Limit <= 0 || f.Limit > 500 {
		f.Limit = 50
	}

	const query = `
		SELECT sku, name, category, price_minor, cost_minor, unit, is_active
		FROM products
		WHERE is_active
		  AND ($1 = '' OR category = $1)
		  AND ($2 = '' OR name ILIKE '%' || $2 || '%')
		  AND ($3 = '' OR sku > $3)
		ORDER BY sku
		LIMIT $4`

	rows, err := s.pool.Query(ctx, query, f.Category, f.NameQuery, f.Cursor, f.Limit)
	if err != nil {
		return nil, fmt.Errorf("catalog: list products: %w", err)
	}
	defer rows.Close()

	out := make([]Product, 0, f.Limit)
	for rows.Next() {
		var p Product
		if err := rows.Scan(&p.SKU, &p.Name, &p.Category, &p.PriceMinor,
			&p.CostMinor, &p.Unit, &p.IsActive); err != nil {
			return nil, fmt.Errorf("catalog: scan product: %w", err)
		}
		out = append(out, p)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("catalog: iterate products: %w", err)
	}
	return out, nil
}

// CustomerDiscount returns the customer's discount in basis points
// (100 = 1 %). Zero when the customer is unknown, so pricing never fails
// because of a missing special condition.
func (s *Store) CustomerDiscount(ctx context.Context, customerID string) (int32, error) {
	if customerID == "" {
		return 0, nil
	}

	const query = `SELECT discount_bp FROM customers WHERE customer_id = $1`

	var bp int32
	err := s.pool.QueryRow(ctx, query, customerID).Scan(&bp)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("catalog: get discount for %s: %w", customerID, err)
	}
	return bp, nil
}

// ApplyDiscount applies a basis-point discount to a price in minor units.
//
// Integer arithmetic with explicit rounding half-up: the same formula is
// reproduced in the dbt model `stg_order_items`, so the margin computed in
// ClickHouse matches the price charged in the order to the kopeck.
func ApplyDiscount(priceMinor int64, discountBP int32) int64 {
	if discountBP <= 0 {
		return priceMinor
	}
	if discountBP >= 10000 {
		return 0
	}
	discount := (priceMinor*int64(discountBP) + 5000) / 10000
	return priceMinor - discount
}
