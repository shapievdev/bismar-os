package internal

import (
	"context"
	"errors"
	"log/slog"
	"slices"

	connect "connectrpc.com/connect/v2"
	"google.golang.org/protobuf/types/known/timestamppb"

	stockv1 "pro.bismar/aios/services/gen/bismar/stock/v1"
	"pro.bismar/aios/services/stock-svc/internal/ledger"
)

// Service implements bismar.stock.v1.StockService.
type Service struct {
	store *Store
	log   *slog.Logger
}

// NewService builds the handler.
func NewService(store *Store, log *slog.Logger) *Service {
	return &Service{store: store, log: log}
}

// GetStock returns current levels.
func (s *Service) GetStock(
	ctx context.Context,
	req *stockv1.GetStockRequest,
) (*stockv1.GetStockResponse, error) {
	levels, err := s.store.GetLevels(ctx, req.GetWarehouseId(), req.GetSkus())
	if err != nil {
		return nil, err
	}

	out := make([]*stockv1.StockLevel, 0, len(levels))
	for _, l := range levels {
		out = append(out, &stockv1.StockLevel{
			Sku:         l.SKU,
			WarehouseId: l.WarehouseID,
			Quantity:    l.Quantity,
			Reserved:    l.Reserved,
			Available:   l.Available(),
		})
	}
	return &stockv1.GetStockResponse{Levels: out}, nil
}

// ReserveStock reserves stock for an order.
//
// "Not enough stock" is returned as a successful response with reserved=false,
// not as an error: the Temporal workflow needs to branch on it, and an RPC
// error would make it indistinguishable from a transport failure worth retrying.
func (s *Service) ReserveStock(
	ctx context.Context,
	req *stockv1.ReserveStockRequest,
) (*stockv1.ReserveStockResponse, error) {
	if req.GetOrderId() == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, "order_id is required")
	}
	if req.GetWarehouseId() == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, "warehouse_id is required")
	}
	if len(req.GetLines()) == 0 {
		return nil, connect.NewError(connect.CodeInvalidArgument, "at least one line is required")
	}

	lines := make([]ReserveLine, 0, len(req.GetLines()))
	for _, l := range req.GetLines() {
		lines = append(lines, ReserveLine{SKU: l.GetSku(), Quantity: l.GetQuantity()})
	}

	result, err := s.store.Reserve(ctx,
		req.GetOrderId(), req.GetWarehouseId(), req.GetIdempotencyKey(), lines)
	if err != nil {
		if errors.Is(err, ErrInsufficientStock) {
			return nil, connect.NewError(connect.CodeFailedPrecondition, err.Error()).
				WithCause(err)
		}
		return nil, err
	}

	if !result.Reserved {
		s.log.InfoContext(ctx, "reservation rejected: not enough stock",
			slog.String("order_id", req.GetOrderId()),
			slog.Any("insufficient_skus", result.InsufficientSKUs))
	}

	return &stockv1.ReserveStockResponse{
		Reserved:         result.Reserved,
		InsufficientSkus: result.InsufficientSKUs,
		ReservationId:    result.ReservationID,
	}, nil
}

// ReleaseStock returns reserved stock. Used as the compensating activity when
// an order is cancelled or an approval is rejected.
func (s *Service) ReleaseStock(
	ctx context.Context,
	req *stockv1.ReleaseStockRequest,
) (*stockv1.ReleaseStockResponse, error) {
	if req.GetReservationId() == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, "reservation_id is required")
	}

	released, err := s.store.Release(ctx, req.GetReservationId())
	if err != nil {
		if errors.Is(err, ErrReservationNotFound) {
			return nil, connect.Errorf(connect.CodeNotFound,
				"reservation %s not found", req.GetReservationId()).WithCause(err)
		}
		return nil, err
	}
	return &stockv1.ReleaseStockResponse{Released: released}, nil
}

// ListMovements reads the movement journal. Which store answers depends on
// STOCK_LEDGER_BACKEND — Postgres by default, YDB under the `ydb` profile.
func (s *Service) ListMovements(
	ctx context.Context,
	req *stockv1.ListMovementsRequest,
) (*stockv1.ListMovementsResponse, error) {
	movements, err := s.store.ListMovements(ctx, ledger.Query{
		SKU:         req.GetSku(),
		WarehouseID: req.GetWarehouseId(),
		Limit:       int(req.GetLimit()),
	})
	if err != nil {
		return nil, err
	}

	out := make([]*stockv1.Movement, 0, len(movements))
	for _, m := range movements {
		out = append(out, &stockv1.Movement{
			MovementId:   m.MovementID,
			Sku:          m.SKU,
			WarehouseId:  m.WarehouseID,
			MovementType: toProtoMovementType(m.Type),
			Quantity:     m.Quantity,
			OrderId:      m.OrderID,
			OccurredAt:   timestamppb.New(m.OccurredAt),
		})
	}
	return &stockv1.ListMovementsResponse{Movements: out}, nil
}

func toProtoMovementType(t ledger.MovementType) stockv1.MovementType {
	switch t {
	case ledger.MovementReceipt:
		return stockv1.MovementType_MOVEMENT_TYPE_RECEIPT
	case ledger.MovementReserve:
		return stockv1.MovementType_MOVEMENT_TYPE_RESERVE
	case ledger.MovementRelease:
		return stockv1.MovementType_MOVEMENT_TYPE_RELEASE
	case ledger.MovementShipment:
		return stockv1.MovementType_MOVEMENT_TYPE_SHIPMENT
	case ledger.MovementAdjustment:
		return stockv1.MovementType_MOVEMENT_TYPE_ADJUSTMENT
	default:
		return stockv1.MovementType_MOVEMENT_TYPE_UNSPECIFIED
	}
}

func sortedKeys(m map[string]int64) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}
