package internal

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	connect "connectrpc.com/connect/v2"
	"github.com/google/uuid"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	"google.golang.org/protobuf/types/known/timestamppb"

	catalogv1 "pro.bismar/aios/services/gen/bismar/catalog/v1"
	"pro.bismar/aios/services/gen/bismar/catalog/v1/catalogv1connect"
	commonv1 "pro.bismar/aios/services/gen/bismar/common/v1"
	ordersv1 "pro.bismar/aios/services/gen/bismar/orders/v1"
	"pro.bismar/aios/services/pkg/auth"
)

// Workflow identifiers shared with the Temporal worker in services/workflows.
const (
	WorkflowTypeOrderFulfillment = "OrderFulfillment"
	SignalApproveOrder           = "approve-order"
)

// ApprovalSignal is the payload of the human approval signal.
// Duplicated by value (not import) in services/workflows: the worker and the
// service are separate deployables, and a shared struct would couple their
// release cycles. The field names are the contract.
type ApprovalSignal struct {
	Approved   bool   `json:"approved"`
	ApprovedBy string `json:"approved_by"`
	Comment    string `json:"comment"`
}

// OrderFulfillmentInput is the workflow argument.
type OrderFulfillmentInput struct {
	OrderID            string            `json:"order_id"`
	CustomerID         string            `json:"customer_id"`
	WarehouseID        string            `json:"warehouse_id"`
	TotalMinor         int64             `json:"total_minor"`
	Lines              map[string]int64  `json:"lines"`
	ApprovalThreshold  int64             `json:"approval_threshold"`
	RequestedBy        string            `json:"requested_by"`
	PropagatedUserMeta map[string]string `json:"propagated_user_meta"`
}

// Service implements bismar.orders.v1.OrderService.
type Service struct {
	store             *Store
	catalog           catalogv1connect.CatalogServiceClient
	temporal          client.Client
	taskQueue         string
	approvalThreshold int64
	log               *slog.Logger
}

// Options configures the service.
type Options struct {
	Store             *Store
	Catalog           catalogv1connect.CatalogServiceClient
	Temporal          client.Client
	TaskQueue         string
	ApprovalThreshold int64
	Log               *slog.Logger
}

// NewService builds the handler.
func NewService(opts Options) *Service {
	return &Service{
		store:             opts.Store,
		catalog:           opts.Catalog,
		temporal:          opts.Temporal,
		taskQueue:         opts.TaskQueue,
		approvalThreshold: opts.ApprovalThreshold,
		log:               opts.Log,
	}
}

// CreateOrder prices the basket, writes the order with its event, and starts
// the fulfillment workflow.
//
// Order of operations matters: the order is committed first, then the workflow
// starts. If the workflow start fails, the order exists in status NEW and the
// reconciliation asset in Dagster picks it up — which is recoverable. The
// reverse order would leave a workflow waiting for an order that never existed.
func (s *Service) CreateOrder(
	ctx context.Context,
	req *ordersv1.CreateOrderRequest,
) (*ordersv1.CreateOrderResponse, error) {
	user, err := auth.RequireRole(ctx,
		auth.RoleSalesManager, auth.RoleCommercialDirector, auth.RoleCEO)
	if err != nil {
		return nil, err
	}

	if req.GetCustomerId() == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, "customer_id is required")
	}
	lines := req.GetLines()
	switch {
	case len(lines) == 0:
		return nil, connect.NewError(connect.CodeInvalidArgument, "at least one line is required")
	case len(lines) > maxOrderLinesPerRequest:
		return nil, connect.Errorf(connect.CodeInvalidArgument,
			"at most %d lines per order, got %d", maxOrderLinesPerRequest, len(lines))
	}

	customer, err := s.store.GetCustomer(ctx, req.GetCustomerId())
	if errors.Is(err, ErrCustomerNotFound) {
		return nil, connect.Errorf(connect.CodeNotFound,
			"customer %s not found", req.GetCustomerId()).WithCause(err)
	}
	if err != nil {
		return nil, err
	}

	// A sales manager may only order for their own customers. Checked here and
	// not only in the UI, because the UI is not a security boundary.
	if user.HasRole(auth.RoleSalesManager) &&
		!user.HasAnyRole(auth.RoleAdmin, auth.RoleCEO, auth.RoleCommercialDirector) &&
		customer.ManagerID != user.ManagerID {
		return nil, connect.Errorf(connect.CodePermissionDenied,
			"customer %s belongs to another manager", customer.CustomerID)
	}

	order, err := s.buildOrder(ctx, req, customer)
	if err != nil {
		return nil, err
	}

	workflowID := "order-" + order.OrderID
	order.WorkflowID = workflowID

	created, err := s.store.CreateOrder(ctx, order, req.GetIdempotencyKey())
	if err != nil {
		return nil, err
	}
	if !created {
		s.log.InfoContext(ctx, "returning the order created by an earlier identical request",
			slog.String("order_id", order.OrderID),
			slog.String("idempotency_key", req.GetIdempotencyKey()))
		return &ordersv1.CreateOrderResponse{
			Order:      toProtoOrder(*order),
			WorkflowId: order.WorkflowID,
		}, nil
	}

	if err := s.startWorkflow(ctx, order, user); err != nil {
		// The order is committed and its event is in the outbox; only the
		// workflow is missing. Report it rather than hiding it, but do not
		// roll back a valid order.
		s.log.ErrorContext(ctx, "order committed but the fulfillment workflow did not start",
			slog.String("order_id", order.OrderID), slog.Any("error", err))
		return nil, connect.Errorf(connect.CodeInternal,
			"order %s was created but fulfillment did not start", order.OrderID).
			WithCause(err)
	}

	return &ordersv1.CreateOrderResponse{
		Order:      toProtoOrder(*order),
		WorkflowId: order.WorkflowID,
	}, nil
}

// buildOrder resolves prices through catalog-svc and assembles the order.
func (s *Service) buildOrder(
	ctx context.Context,
	req *ordersv1.CreateOrderRequest,
	customer Customer,
) (*Order, error) {
	skus := make([]string, 0, len(req.GetLines()))
	for _, l := range req.GetLines() {
		if l.GetQuantity() <= 0 {
			return nil, connect.Errorf(connect.CodeInvalidArgument,
				"quantity for %s must be positive", l.GetSku())
		}
		skus = append(skus, l.GetSku())
	}

	// Prices come from catalog-svc, never computed here: the discount rule
	// lives in exactly one place so the order total and the margin in the
	// ClickHouse mart agree to the kopeck.
	priceResp, err := s.catalog.GetPrices(ctx, &catalogv1.GetPricesRequest{
		Skus:       skus,
		CustomerId: customer.CustomerID,
	})
	if err != nil {
		return nil, fmt.Errorf("orders: get prices: %w", err)
	}

	// Category and cost come from the same service, in one batched call.
	productResp, err := s.catalog.GetProducts(ctx, &catalogv1.GetProductsRequest{Skus: skus})
	if err != nil {
		return nil, fmt.Errorf("orders: get products: %w", err)
	}
	meta := productResp.GetProducts()

	order := &Order{
		OrderID:     "ORD-" + uuid.NewString(),
		CustomerID:  customer.CustomerID,
		ManagerID:   customer.ManagerID,
		Region:      customer.Region,
		WarehouseID: req.GetWarehouseId(),
		Status:      StatusNew,
		Items:       make([]Item, 0, len(req.GetLines())),
	}
	if order.WarehouseID == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, "warehouse_id is required")
	}

	for i, l := range req.GetLines() {
		price, ok := priceResp.GetPrices()[l.GetSku()]
		if !ok {
			return nil, connect.Errorf(connect.CodeFailedPrecondition,
				"no active price for SKU %s", l.GetSku())
		}
		product := meta[l.GetSku()]
		item := Item{
			LineNo:     int32(i + 1),
			SKU:        l.GetSku(),
			Category:   product.GetCategory(),
			Quantity:   l.GetQuantity(),
			PriceMinor: price.GetAmountMinor(),
			CostMinor:  product.GetCost().GetAmountMinor(),
		}
		order.Items = append(order.Items, item)
		order.TotalMinor += item.PriceMinor * item.Quantity
	}

	return order, nil
}

func (s *Service) startWorkflow(ctx context.Context, order *Order, user *auth.User) error {
	lines := make(map[string]int64, len(order.Items))
	for _, it := range order.Items {
		lines[it.SKU] += it.Quantity
	}

	input := OrderFulfillmentInput{
		OrderID:           order.OrderID,
		CustomerID:        order.CustomerID,
		WarehouseID:       order.WarehouseID,
		TotalMinor:        order.TotalMinor,
		Lines:             lines,
		ApprovalThreshold: s.approvalThreshold,
		RequestedBy:       user.Username,
		// The activities call stock-svc and orders-svc, which expect a user
		// context. Carrying it in the workflow input keeps the chain of
		// authorization intact across an asynchronous boundary.
		PropagatedUserMeta: map[string]string{
			auth.HeaderSubject:   user.Subject,
			auth.HeaderUsername:  user.Username,
			auth.HeaderManagerID: user.ManagerID,
			auth.HeaderRegion:    user.Region,
		},
	}

	_, err := s.temporal.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID:        order.WorkflowID,
		TaskQueue: s.taskQueue,
		// A retried CreateOrder must not start a second workflow for the same
		// order; only a failed run may be retried under the same id.
		WorkflowIDReusePolicy: enumspb.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE_FAILED_ONLY,
		WorkflowRunTimeout:    7 * 24 * time.Hour,
		WorkflowTaskTimeout:   10 * time.Second,
	}, WorkflowTypeOrderFulfillment, input)
	return err
}

// GetOrder reads one order.
func (s *Service) GetOrder(
	ctx context.Context,
	req *ordersv1.GetOrderRequest,
) (*ordersv1.GetOrderResponse, error) {
	user, err := auth.MustFromContext(ctx)
	if err != nil {
		return nil, err
	}

	order, err := s.store.GetOrder(ctx, "", req.GetOrderId())
	if errors.Is(err, ErrNotFound) {
		return nil, connect.Errorf(connect.CodeNotFound,
			"order %s not found", req.GetOrderId()).WithCause(err)
	}
	if err != nil {
		return nil, err
	}

	if !visibleTo(user, order) {
		// Deliberately NotFound and not PermissionDenied: telling a manager
		// that an order exists but belongs to someone else is already a leak.
		return nil, connect.Errorf(connect.CodeNotFound,
			"order %s not found", req.GetOrderId())
	}

	return &ordersv1.GetOrderResponse{Order: toProtoOrder(order)}, nil
}

// ListOrders returns a page of orders the caller may see.
func (s *Service) ListOrders(
	ctx context.Context,
	req *ordersv1.ListOrdersRequest,
) (*ordersv1.ListOrdersResponse, error) {
	user, err := auth.MustFromContext(ctx)
	if err != nil {
		return nil, err
	}

	page := req.GetPage()
	limit := int(page.GetLimit())
	if limit <= 0 {
		limit = defaultOrderPageSize
	}

	filter := ListFilter{
		CustomerID: req.GetCustomerId(),
		Status:     statusToString(req.GetStatus()),
		Limit:      limit + 1,
		Cursor:     page.GetCursor(),
	}
	applyRowLevelSecurity(user, &filter)

	orders, err := s.store.ListOrders(ctx, filter)
	if err != nil {
		return nil, err
	}

	hasMore := len(orders) > limit
	if hasMore {
		orders = orders[:limit]
	}

	out := make([]*ordersv1.Order, 0, len(orders))
	for _, o := range orders {
		out = append(out, toProtoOrder(o))
	}

	info := &commonv1.PageInfo{HasMore: hasMore}
	if hasMore && len(orders) > 0 {
		info.NextCursor = orders[len(orders)-1].OrderID
	}

	return &ordersv1.ListOrdersResponse{Orders: out, PageInfo: info}, nil
}

// ConfirmOrder is called by the Temporal activity after reservation and, for
// large orders, after approval.
func (s *Service) ConfirmOrder(
	ctx context.Context,
	req *ordersv1.ConfirmOrderRequest,
) (*ordersv1.ConfirmOrderResponse, error) {
	if req.GetOrderId() == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, "order_id is required")
	}

	existing, err := s.store.GetOrder(ctx, "", req.GetOrderId())
	if errors.Is(err, ErrNotFound) {
		return nil, connect.Errorf(connect.CodeNotFound,
			"order %s not found", req.GetOrderId()).WithCause(err)
	}
	if err != nil {
		return nil, err
	}

	// Idempotent: a retried activity on an already confirmed order returns the
	// order instead of emitting a second OrderConfirmed event.
	if existing.Status == StatusConfirmed {
		return &ordersv1.ConfirmOrderResponse{Order: toProtoOrder(existing)}, nil
	}

	order, err := s.store.Confirm(ctx, existing.CustomerID, req.GetOrderId(), req.GetApprovedBy())
	if err != nil {
		return nil, err
	}
	order.Items = existing.Items

	return &ordersv1.ConfirmOrderResponse{Order: toProtoOrder(order)}, nil
}

// ApproveOrder signals the waiting workflow. Only a commercial director (or
// admin) may do it — the same rule the workflow assumes when it waits.
func (s *Service) ApproveOrder(
	ctx context.Context,
	req *ordersv1.ApproveOrderRequest,
) (*ordersv1.ApproveOrderResponse, error) {
	user, err := auth.RequireRole(ctx, auth.RoleCommercialDirector)
	if err != nil {
		return nil, err
	}

	workflowID := req.GetWorkflowId()
	if workflowID == "" {
		if req.GetOrderId() == "" {
			return nil, connect.NewError(connect.CodeInvalidArgument,
				"either workflow_id or order_id is required")
		}
		order, err := s.store.GetOrder(ctx, "", req.GetOrderId())
		if err != nil {
			return nil, connect.Errorf(connect.CodeNotFound,
				"order %s not found", req.GetOrderId()).WithCause(err)
		}
		workflowID = order.WorkflowID
	}
	if workflowID == "" {
		return nil, connect.Errorf(connect.CodeFailedPrecondition,
			"order %s has no fulfillment workflow", req.GetOrderId())
	}

	if err := s.temporal.SignalWorkflow(ctx, workflowID, "", SignalApproveOrder,
		ApprovalSignal{
			Approved:   req.GetApproved(),
			ApprovedBy: user.Username,
			Comment:    req.GetComment(),
		}); err != nil {
		return nil, connect.Errorf(connect.CodeFailedPrecondition,
			"could not signal workflow %s", workflowID).WithCause(err)
	}

	s.log.InfoContext(ctx, "approval signal sent",
		slog.String("workflow_id", workflowID),
		slog.Bool("approved", req.GetApproved()),
		slog.String("approved_by", user.Username))

	return &ordersv1.ApproveOrderResponse{SignalSent: true}, nil
}

// applyRowLevelSecurity narrows a listing filter to what the caller may see.
// The rules mirror the Cube security context in data/cube/cube.js, so the list
// in the web UI and the numbers on the dashboard describe the same set of orders.
func applyRowLevelSecurity(user *auth.User, f *ListFilter) {
	switch {
	case user.HasAnyRole(auth.RoleAdmin, auth.RoleCEO, auth.RoleAnalyst):
		// Full visibility.
	case user.HasRole(auth.RoleSalesManager):
		f.ManagerID = user.ManagerID
	case user.HasAnyRole(auth.RoleCommercialDirector, auth.RoleFinanceDirector,
		auth.RoleLogisticsDirector, auth.RoleWarehouse):
		f.Region = user.Region
	default:
		// Unknown role: show nothing rather than everything.
		f.ManagerID = "__none__"
	}
}

func visibleTo(user *auth.User, o Order) bool {
	switch {
	case user.HasAnyRole(auth.RoleAdmin, auth.RoleCEO, auth.RoleAnalyst):
		return true
	case user.HasRole(auth.RoleSalesManager):
		return o.ManagerID == user.ManagerID
	case user.HasAnyRole(auth.RoleCommercialDirector, auth.RoleFinanceDirector,
		auth.RoleLogisticsDirector, auth.RoleWarehouse):
		return o.Region == user.Region || user.Region == ""
	default:
		return false
	}
}

func toProtoOrder(o Order) *ordersv1.Order {
	items := make([]*ordersv1.OrderItem, 0, len(o.Items))
	for _, it := range o.Items {
		items = append(items, &ordersv1.OrderItem{
			Sku:      it.SKU,
			Quantity: it.Quantity,
			Price:    &commonv1.Money{AmountMinor: it.PriceMinor, CurrencyCode: currencyRUB},
			Cost:     &commonv1.Money{AmountMinor: it.CostMinor, CurrencyCode: currencyRUB},
		})
	}

	return &ordersv1.Order{
		OrderId:     o.OrderID,
		CustomerId:  o.CustomerID,
		ManagerId:   o.ManagerID,
		Region:      o.Region,
		WarehouseId: o.WarehouseID,
		Status:      statusFromString(o.Status),
		Total:       &commonv1.Money{AmountMinor: o.TotalMinor, CurrencyCode: currencyRUB},
		Items:       items,
		CreatedAt:   timestamppb.New(o.CreatedAt),
		UpdatedAt:   timestamppb.New(o.UpdatedAt),
		WorkflowId:  o.WorkflowID,
	}
}

func statusFromString(s string) ordersv1.OrderStatus {
	switch s {
	case StatusNew:
		return ordersv1.OrderStatus_ORDER_STATUS_NEW
	case StatusReserved:
		return ordersv1.OrderStatus_ORDER_STATUS_RESERVED
	case StatusAwaitingApproval:
		return ordersv1.OrderStatus_ORDER_STATUS_AWAITING_APPROVAL
	case StatusConfirmed:
		return ordersv1.OrderStatus_ORDER_STATUS_CONFIRMED
	case StatusShipped:
		return ordersv1.OrderStatus_ORDER_STATUS_SHIPPED
	case StatusCancelled:
		return ordersv1.OrderStatus_ORDER_STATUS_CANCELLED
	default:
		return ordersv1.OrderStatus_ORDER_STATUS_UNSPECIFIED
	}
}

func statusToString(s ordersv1.OrderStatus) string {
	switch s {
	case ordersv1.OrderStatus_ORDER_STATUS_NEW:
		return StatusNew
	case ordersv1.OrderStatus_ORDER_STATUS_RESERVED:
		return StatusReserved
	case ordersv1.OrderStatus_ORDER_STATUS_AWAITING_APPROVAL:
		return StatusAwaitingApproval
	case ordersv1.OrderStatus_ORDER_STATUS_CONFIRMED:
		return StatusConfirmed
	case ordersv1.OrderStatus_ORDER_STATUS_SHIPPED:
		return StatusShipped
	case ordersv1.OrderStatus_ORDER_STATUS_CANCELLED:
		return StatusCancelled
	default:
		return ""
	}
}

// SetOrderStatus moves an order through its lifecycle.
//
// Only Temporal activities call it, which is why there is no role check beyond
// the propagated user context: the workflow already ran the authorization when
// the order was created, and the status machine itself is validated by the
// CHECK constraint in the schema.
func (s *Service) SetOrderStatus(
	ctx context.Context,
	req *ordersv1.SetOrderStatusRequest,
) (*ordersv1.SetOrderStatusResponse, error) {
	if req.GetOrderId() == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, "order_id is required")
	}
	status := statusToString(req.GetStatus())
	if status == "" {
		return nil, connect.Errorf(connect.CodeInvalidArgument,
			"status %s is not a valid order status", req.GetStatus())
	}

	customerID := req.GetCustomerId()
	if customerID == "" {
		existing, err := s.store.GetOrder(ctx, "", req.GetOrderId())
		if err != nil {
			return nil, connect.Errorf(connect.CodeNotFound,
				"order %s not found", req.GetOrderId()).WithCause(err)
		}
		customerID = existing.CustomerID
	}

	if err := s.store.SetStatus(ctx, customerID, req.GetOrderId(), status); err != nil {
		if errors.Is(err, ErrNotFound) {
			return nil, connect.Errorf(connect.CodeNotFound,
				"order %s not found", req.GetOrderId()).WithCause(err)
		}
		return nil, err
	}

	order, err := s.store.GetOrder(ctx, customerID, req.GetOrderId())
	if err != nil {
		return nil, err
	}
	return &ordersv1.SetOrderStatusResponse{Order: toProtoOrder(order)}, nil
}

// CancelOrder cancels an order and emits OrderCancelled through the outbox.
// Called by the compensating Temporal activity.
func (s *Service) CancelOrder(
	ctx context.Context,
	req *ordersv1.CancelOrderRequest,
) (*ordersv1.CancelOrderResponse, error) {
	if req.GetOrderId() == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, "order_id is required")
	}

	existing, err := s.store.GetOrder(ctx, req.GetCustomerId(), req.GetOrderId())
	if errors.Is(err, ErrNotFound) {
		return nil, connect.Errorf(connect.CodeNotFound,
			"order %s not found", req.GetOrderId()).WithCause(err)
	}
	if err != nil {
		return nil, err
	}

	// Idempotent: compensation may run more than once, and a second
	// OrderCancelled event would show up as a duplicate in the marts.
	if existing.Status == StatusCancelled {
		return &ordersv1.CancelOrderResponse{Order: toProtoOrder(existing)}, nil
	}

	if err := s.store.Cancel(ctx, existing.CustomerID, req.GetOrderId(), req.GetReason()); err != nil {
		return nil, err
	}

	order, err := s.store.GetOrder(ctx, existing.CustomerID, req.GetOrderId())
	if err != nil {
		return nil, err
	}
	return &ordersv1.CancelOrderResponse{Order: toProtoOrder(order)}, nil
}
