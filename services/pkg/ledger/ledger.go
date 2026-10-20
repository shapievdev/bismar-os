// Package ledger stores the stock movement journal behind an interface.
//
// The journal is append-only and write-heavy: every receipt, reservation,
// release and shipment adds a row, and the queries that matter are "last N
// movements for this SKU". That profile is exactly what YDB is built for, so
// the implementation is swappable: Postgres by default, YDB under the `ydb`
// compose profile (STOCK_LEDGER_BACKEND).
//
// Keeping it behind an interface is not speculative generality — it is what
// makes the comparison in scripts/bench-ledger.sh an apples-to-apples one:
// the same service, the same calls, a different store.
package ledger

import (
	"context"
	"fmt"
	"time"
)

// MovementType enumerates the reasons stock changes.
type MovementType string

// Movement types. The values are stored as text and are checked by a
// CHECK constraint in the Postgres schema, so they are part of the contract.
const (
	MovementReceipt    MovementType = "RECEIPT"
	MovementReserve    MovementType = "RESERVE"
	MovementRelease    MovementType = "RELEASE"
	MovementShipment   MovementType = "SHIPMENT"
	MovementAdjustment MovementType = "ADJUSTMENT"
)

// Valid reports whether t is one of the known movement types.
func (t MovementType) Valid() bool {
	switch t {
	case MovementReceipt, MovementReserve, MovementRelease,
		MovementShipment, MovementAdjustment:
		return true
	default:
		return false
	}
}

// Movement is one journal entry.
type Movement struct {
	MovementID  string
	WarehouseID string
	SKU         string
	Type        MovementType
	// Quantity is signed: a reservation is negative available stock, a receipt
	// is positive. Storing the sign rather than deriving it from Type means a
	// correction can be expressed without inventing a new movement type.
	Quantity   int64
	OrderID    string
	OccurredAt time.Time
}

// Validate checks a movement before it is written.
func (m Movement) Validate() error {
	switch {
	case m.MovementID == "":
		return fmt.Errorf("ledger: movement_id is required")
	case m.WarehouseID == "":
		return fmt.Errorf("ledger: warehouse_id is required")
	case m.SKU == "":
		return fmt.Errorf("ledger: sku is required")
	case !m.Type.Valid():
		return fmt.Errorf("ledger: unknown movement type %q", m.Type)
	case m.Quantity == 0:
		return fmt.Errorf("ledger: quantity must not be zero")
	}
	return nil
}

// Query describes a journal read.
type Query struct {
	SKU         string
	WarehouseID string
	Limit       int
}

// Ledger is the stock movement journal.
type Ledger interface {
	// Append writes movements. Implementations must be idempotent on
	// MovementID: a retried activity must not double-count stock.
	Append(ctx context.Context, movements ...Movement) error

	// List returns movements newest first.
	List(ctx context.Context, q Query) ([]Movement, error)

	// Ping is used as a readiness check.
	Ping(ctx context.Context) error

	// Close releases resources.
	Close() error

	// Backend names the implementation, for logs and for the benchmark output.
	Backend() string
}
