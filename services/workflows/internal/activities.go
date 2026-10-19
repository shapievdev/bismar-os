package internal

import (
	"context"
	"fmt"
	"log/slog"

	connect "connectrpc.com/connect/v2"
	"go.temporal.io/sdk/temporal"

	ordersv1 "pro.bismar/aios/services/gen/bismar/orders/v1"
	"pro.bismar/aios/services/gen/bismar/orders/v1/ordersv1connect"
	stockv1 "pro.bismar/aios/services/gen/bismar/stock/v1"
	"pro.bismar/aios/services/gen/bismar/stock/v1/stockv1connect"
	"pro.bismar/aios/services/pkg/transport"
)

// Activity names, registered with the worker and referenced from the workflow.
const (
	ActivityReserveStock   = "ReserveStock"
	ActivityReleaseStock   = "ReleaseStock"
	ActivityConfirmOrder   = "ConfirmOrder"
	ActivityCancelOrder    = "CancelOrder"
	ActivitySetOrderStatus = "SetOrderStatus"
)

// Error types used to mark failures as non-retryable.
//
// Without them, "not enough stock" would be retried eight times with backoff
// before the workflow could react — a minute of pointless work and a confusing
// history.
const (
	ErrTypeInsufficientStock = "InsufficientStock"
	ErrTypeInvalidOrder      = "InvalidOrder"
)

// Activity inputs. Each carries UserMeta so the authorization context of the
// person who created the order travels with the asynchronous work.
type (
	// ReserveStockInput is the input of the ReserveStock activity.
	ReserveStockInput struct {
		OrderID        string            `json:"order_id"`
		WarehouseID    string            `json:"warehouse_id"`
		Lines          map[string]int64  `json:"lines"`
		IdempotencyKey string            `json:"idempotency_key"`
		UserMeta       map[string]string `json:"user_meta"`
	}

	// ReserveStockResult is the output of the ReserveStock activity.
	ReserveStockResult struct {
		Reserved         bool     `json:"reserved"`
		ReservationID    string   `json:"reservation_id"`
		InsufficientSKUs []string `json:"insufficient_skus"`
	}

	// ReleaseStockInput is the input of the ReleaseStock activity.
	ReleaseStockInput struct {
		ReservationID string            `json:"reservation_id"`
		UserMeta      map[string]string `json:"user_meta"`
	}

	// ConfirmOrderInput is the input of the ConfirmOrder activity.
	ConfirmOrderInput struct {
		OrderID    string            `json:"order_id"`
		CustomerID string            `json:"customer_id"`
		ApprovedBy string            `json:"approved_by"`
		UserMeta   map[string]string `json:"user_meta"`
	}

	// CancelOrderInput is the input of the CancelOrder activity.
	CancelOrderInput struct {
		OrderID    string            `json:"order_id"`
		CustomerID string            `json:"customer_id"`
		Reason     string            `json:"reason"`
		UserMeta   map[string]string `json:"user_meta"`
	}

	// SetOrderStatusInput is the input of the SetOrderStatus activity.
	SetOrderStatusInput struct {
		OrderID    string            `json:"order_id"`
		CustomerID string            `json:"customer_id"`
		Status     string            `json:"status"`
		UserMeta   map[string]string `json:"user_meta"`
	}
)

// Activities holds the clients the activities call.
type Activities struct {
	stock  stockv1connect.StockServiceClient
	orders ordersv1connect.OrderServiceClient
	log    *slog.Logger
}

// NewActivities builds the activity set.
func NewActivities(
	stock stockv1connect.StockServiceClient,
	orders ordersv1connect.OrderServiceClient,
	log *slog.Logger,
) *Activities {
	return &Activities{stock: stock, orders: orders, log: log}
}

// ReserveStock reserves stock for an order.
func (a *Activities) ReserveStock(ctx context.Context, in ReserveStockInput) (ReserveStockResult, error) {
	lines := make([]*stockv1.ReserveLine, 0, len(in.Lines))
	for sku, qty := range in.Lines {
		lines = append(lines, &stockv1.ReserveLine{Sku: sku, Quantity: qty})
	}

	ctx = withUserMeta(ctx, in.UserMeta)
	resp, err := a.stock.ReserveStock(ctx, &stockv1.ReserveStockRequest{
		OrderId:        in.OrderID,
		WarehouseId:    in.WarehouseID,
		Lines:          lines,
		IdempotencyKey: in.IdempotencyKey,
	})
	if err != nil {
		return ReserveStockResult{}, classify(err, "reserve stock for "+in.OrderID)
	}

	return ReserveStockResult{
		Reserved:         resp.GetReserved(),
		ReservationID:    resp.GetReservationId(),
		InsufficientSKUs: resp.GetInsufficientSkus(),
	}, nil
}

// ReleaseStock returns reserved stock. Compensating activity.
func (a *Activities) ReleaseStock(ctx context.Context, in ReleaseStockInput) error {
	if in.ReservationID == "" {
		// Nothing was reserved; releasing nothing is success, not an error.
		return nil
	}

	ctx = withUserMeta(ctx, in.UserMeta)
	if _, err := a.stock.ReleaseStock(ctx, &stockv1.ReleaseStockRequest{
		ReservationId: in.ReservationID,
	}); err != nil {
		// A reservation that no longer exists is fine for a compensation:
		// the desired end state (nothing held) is already true.
		if connect.CodeOf(err) == connect.CodeNotFound {
			a.log.WarnContext(ctx, "reservation already gone, nothing to release",
				slog.String("reservation_id", in.ReservationID))
			return nil
		}
		return classify(err, "release reservation "+in.ReservationID)
	}
	return nil
}

// ConfirmOrder confirms the order and emits OrderConfirmed through the outbox.
func (a *Activities) ConfirmOrder(ctx context.Context, in ConfirmOrderInput) error {
	ctx = withUserMeta(ctx, in.UserMeta)
	if _, err := a.orders.ConfirmOrder(ctx, &ordersv1.ConfirmOrderRequest{
		OrderId:    in.OrderID,
		ApprovedBy: in.ApprovedBy,
	}); err != nil {
		return classify(err, "confirm order "+in.OrderID)
	}
	return nil
}

// CancelOrder cancels the order and emits OrderCancelled. Compensating
// activity, idempotent on the service side.
func (a *Activities) CancelOrder(ctx context.Context, in CancelOrderInput) error {
	ctx = withUserMeta(ctx, in.UserMeta)
	if _, err := a.orders.CancelOrder(ctx, &ordersv1.CancelOrderRequest{
		OrderId:    in.OrderID,
		CustomerId: in.CustomerID,
		Reason:     in.Reason,
	}); err != nil {
		if connect.CodeOf(err) == connect.CodeNotFound {
			a.log.WarnContext(ctx, "order already gone, nothing to cancel",
				slog.String("order_id", in.OrderID))
			return nil
		}
		return classify(err, "cancel order "+in.OrderID)
	}
	return nil
}

// SetOrderStatus moves the order through its lifecycle so the web UI shows
// where it stands without querying Temporal.
func (a *Activities) SetOrderStatus(ctx context.Context, in SetOrderStatusInput) error {
	status, ok := orderStatusByName[in.Status]
	if !ok {
		return temporal.NewNonRetryableApplicationError(
			"unknown order status "+in.Status, ErrTypeInvalidOrder, nil)
	}

	ctx = withUserMeta(ctx, in.UserMeta)
	if _, err := a.orders.SetOrderStatus(ctx, &ordersv1.SetOrderStatusRequest{
		OrderId:    in.OrderID,
		CustomerId: in.CustomerID,
		Status:     status,
	}); err != nil {
		return classify(err, "set status of "+in.OrderID+" to "+in.Status)
	}
	return nil
}

// orderStatusByName maps the workflow's string statuses onto the enum.
// Keeping the workflow input as a string avoids putting a generated protobuf
// type into Temporal history, where a renamed enum value would break replay.
var orderStatusByName = map[string]ordersv1.OrderStatus{
	"NEW":               ordersv1.OrderStatus_ORDER_STATUS_NEW,
	"RESERVED":          ordersv1.OrderStatus_ORDER_STATUS_RESERVED,
	"AWAITING_APPROVAL": ordersv1.OrderStatus_ORDER_STATUS_AWAITING_APPROVAL,
	"CONFIRMED":         ordersv1.OrderStatus_ORDER_STATUS_CONFIRMED,
	"SHIPPED":           ordersv1.OrderStatus_ORDER_STATUS_SHIPPED,
	"CANCELLED":         ordersv1.OrderStatus_ORDER_STATUS_CANCELLED,
}

// withUserMeta puts the originating user's identity into the outbound request
// headers so the downstream service applies the same authorization it would
// for a synchronous call.
func withUserMeta(ctx context.Context, meta map[string]string) context.Context {
	if len(meta) == 0 {
		return ctx
	}
	ctx, info := transport.CallContext(ctx)
	h := info.RequestHeader()
	for k, v := range meta {
		if v != "" {
			h.Set(k, v)
		}
	}
	return ctx
}

// classify turns a Connect error into a Temporal error, marking business
// outcomes as non-retryable so the workflow can branch immediately.
func classify(err error, what string) error {
	switch connect.CodeOf(err) {
	case connect.CodeFailedPrecondition:
		return temporal.NewNonRetryableApplicationError(
			what, ErrTypeInsufficientStock, err)
	case connect.CodeInvalidArgument, connect.CodeNotFound, connect.CodePermissionDenied:
		return temporal.NewNonRetryableApplicationError(
			what, ErrTypeInvalidOrder, err)
	default:
		return fmt.Errorf("%s: %w", what, err)
	}
}
