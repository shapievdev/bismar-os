// Package internal implements the api-gateway handlers.
//
// Every handler is a thin forwarder: the gateway's job is to verify the
// Keycloak JWT once, turn it into a user context, and pass it on. It holds no
// business logic — that stays in the domain services, so the rules apply
// whether a request arrives from the browser, from a Temporal activity or from
// an AI director's service account.
package internal

import (
	"context"

	aiv1 "pro.bismar/aios/services/gen/bismar/ai/v1"
	"pro.bismar/aios/services/gen/bismar/ai/v1/aiv1connect"
	catalogv1 "pro.bismar/aios/services/gen/bismar/catalog/v1"
	"pro.bismar/aios/services/gen/bismar/catalog/v1/catalogv1connect"
	ordersv1 "pro.bismar/aios/services/gen/bismar/orders/v1"
	"pro.bismar/aios/services/gen/bismar/orders/v1/ordersv1connect"
	stockv1 "pro.bismar/aios/services/gen/bismar/stock/v1"
	"pro.bismar/aios/services/gen/bismar/stock/v1/stockv1connect"
	"pro.bismar/aios/services/pkg/transport"
)

// CatalogProxy forwards catalog calls.
type CatalogProxy struct {
	upstream catalogv1connect.CatalogServiceClient
}

// NewCatalogProxy builds the proxy.
func NewCatalogProxy(c catalogv1connect.CatalogServiceClient) *CatalogProxy {
	return &CatalogProxy{upstream: c}
}

// GetProduct forwards to catalog-svc.
func (p *CatalogProxy) GetProduct(
	ctx context.Context, req *catalogv1.GetProductRequest,
) (*catalogv1.GetProductResponse, error) {
	ctx, _ = transport.CallContext(ctx)
	return p.upstream.GetProduct(ctx, req)
}

// GetProducts forwards to catalog-svc.
func (p *CatalogProxy) GetProducts(
	ctx context.Context, req *catalogv1.GetProductsRequest,
) (*catalogv1.GetProductsResponse, error) {
	ctx, _ = transport.CallContext(ctx)
	return p.upstream.GetProducts(ctx, req)
}

// ListProducts forwards to catalog-svc.
func (p *CatalogProxy) ListProducts(
	ctx context.Context, req *catalogv1.ListProductsRequest,
) (*catalogv1.ListProductsResponse, error) {
	ctx, _ = transport.CallContext(ctx)
	return p.upstream.ListProducts(ctx, req)
}

// GetPrices forwards to catalog-svc.
func (p *CatalogProxy) GetPrices(
	ctx context.Context, req *catalogv1.GetPricesRequest,
) (*catalogv1.GetPricesResponse, error) {
	ctx, _ = transport.CallContext(ctx)
	return p.upstream.GetPrices(ctx, req)
}

// OrdersProxy forwards order calls.
type OrdersProxy struct {
	upstream ordersv1connect.OrderServiceClient
}

// NewOrdersProxy builds the proxy.
func NewOrdersProxy(c ordersv1connect.OrderServiceClient) *OrdersProxy {
	return &OrdersProxy{upstream: c}
}

// CreateOrder forwards to orders-svc.
func (p *OrdersProxy) CreateOrder(
	ctx context.Context, req *ordersv1.CreateOrderRequest,
) (*ordersv1.CreateOrderResponse, error) {
	ctx, _ = transport.CallContext(ctx)
	return p.upstream.CreateOrder(ctx, req)
}

// GetOrder forwards to orders-svc.
func (p *OrdersProxy) GetOrder(
	ctx context.Context, req *ordersv1.GetOrderRequest,
) (*ordersv1.GetOrderResponse, error) {
	ctx, _ = transport.CallContext(ctx)
	return p.upstream.GetOrder(ctx, req)
}

// ListOrders forwards to orders-svc.
func (p *OrdersProxy) ListOrders(
	ctx context.Context, req *ordersv1.ListOrdersRequest,
) (*ordersv1.ListOrdersResponse, error) {
	ctx, _ = transport.CallContext(ctx)
	return p.upstream.ListOrders(ctx, req)
}

// ConfirmOrder forwards to orders-svc.
func (p *OrdersProxy) ConfirmOrder(
	ctx context.Context, req *ordersv1.ConfirmOrderRequest,
) (*ordersv1.ConfirmOrderResponse, error) {
	ctx, _ = transport.CallContext(ctx)
	return p.upstream.ConfirmOrder(ctx, req)
}

// ApproveOrder forwards to orders-svc, which signals the Temporal workflow.
func (p *OrdersProxy) ApproveOrder(
	ctx context.Context, req *ordersv1.ApproveOrderRequest,
) (*ordersv1.ApproveOrderResponse, error) {
	ctx, _ = transport.CallContext(ctx)
	return p.upstream.ApproveOrder(ctx, req)
}

// StockProxy forwards stock calls.
type StockProxy struct {
	upstream stockv1connect.StockServiceClient
}

// NewStockProxy builds the proxy.
func NewStockProxy(c stockv1connect.StockServiceClient) *StockProxy {
	return &StockProxy{upstream: c}
}

// GetStock forwards to stock-svc.
func (p *StockProxy) GetStock(
	ctx context.Context, req *stockv1.GetStockRequest,
) (*stockv1.GetStockResponse, error) {
	ctx, _ = transport.CallContext(ctx)
	return p.upstream.GetStock(ctx, req)
}

// ReserveStock forwards to stock-svc.
func (p *StockProxy) ReserveStock(
	ctx context.Context, req *stockv1.ReserveStockRequest,
) (*stockv1.ReserveStockResponse, error) {
	ctx, _ = transport.CallContext(ctx)
	return p.upstream.ReserveStock(ctx, req)
}

// ReleaseStock forwards to stock-svc.
func (p *StockProxy) ReleaseStock(
	ctx context.Context, req *stockv1.ReleaseStockRequest,
) (*stockv1.ReleaseStockResponse, error) {
	ctx, _ = transport.CallContext(ctx)
	return p.upstream.ReleaseStock(ctx, req)
}

// ListMovements forwards to stock-svc.
func (p *StockProxy) ListMovements(
	ctx context.Context, req *stockv1.ListMovementsRequest,
) (*stockv1.ListMovementsResponse, error) {
	ctx, _ = transport.CallContext(ctx)
	return p.upstream.ListMovements(ctx, req)
}

// AIProxy forwards AI director calls.
//
// ai-directors-svc only exists under the `ai` profile. The gateway still
// registers the service so that the chat page gets a clear Unavailable instead
// of a 404 when the profile is not up.
type AIProxy struct {
	upstream aiv1connect.AiDirectorServiceClient
}

// NewAIProxy builds the proxy.
func NewAIProxy(c aiv1connect.AiDirectorServiceClient) *AIProxy {
	return &AIProxy{upstream: c}
}

// Ask forwards to ai-directors-svc.
func (p *AIProxy) Ask(
	ctx context.Context, req *aiv1.AskRequest,
) (*aiv1.AskResponse, error) {
	ctx, _ = transport.CallContext(ctx)
	return p.upstream.Ask(ctx, req)
}

// ListProposals forwards to ai-directors-svc.
func (p *AIProxy) ListProposals(
	ctx context.Context, req *aiv1.ListProposalsRequest,
) (*aiv1.ListProposalsResponse, error) {
	ctx, _ = transport.CallContext(ctx)
	return p.upstream.ListProposals(ctx, req)
}

// DecideProposal forwards to ai-directors-svc.
func (p *AIProxy) DecideProposal(
	ctx context.Context, req *aiv1.DecideProposalRequest,
) (*aiv1.DecideProposalResponse, error) {
	ctx, _ = transport.CallContext(ctx)
	return p.upstream.DecideProposal(ctx, req)
}

// DailySummary forwards to ai-directors-svc.
func (p *AIProxy) DailySummary(
	ctx context.Context, req *aiv1.DailySummaryRequest,
) (*aiv1.DailySummaryResponse, error) {
	ctx, _ = transport.CallContext(ctx)
	return p.upstream.DailySummary(ctx, req)
}

// SetOrderStatus forwards to orders-svc. Called by Temporal activities, which
// reach the gateway only in the Kubernetes path; in compose they call the
// service directly.
func (p *OrdersProxy) SetOrderStatus(
	ctx context.Context, req *ordersv1.SetOrderStatusRequest,
) (*ordersv1.SetOrderStatusResponse, error) {
	ctx, _ = transport.CallContext(ctx)
	return p.upstream.SetOrderStatus(ctx, req)
}

// CancelOrder forwards to orders-svc.
func (p *OrdersProxy) CancelOrder(
	ctx context.Context, req *ordersv1.CancelOrderRequest,
) (*ordersv1.CancelOrderResponse, error) {
	ctx, _ = transport.CallContext(ctx)
	return p.upstream.CancelOrder(ctx, req)
}
