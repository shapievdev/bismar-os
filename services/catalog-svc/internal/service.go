package internal

import (
	"context"
	"errors"
	"log/slog"

	connect "connectrpc.com/connect/v2"

	catalogv1 "pro.bismar/aios/services/gen/bismar/catalog/v1"
	commonv1 "pro.bismar/aios/services/gen/bismar/common/v1"
	"pro.bismar/aios/services/pkg/cache"
)

// Service implements bismar.catalog.v1.CatalogService.
type Service struct {
	store *Store
	cache *cache.Cache
	log   *slog.Logger
}

// NewService builds the handler.
func NewService(store *Store, c *cache.Cache, log *slog.Logger) *Service {
	return &Service{store: store, cache: c, log: log}
}

// GetProduct returns a product card, reading through Valkey.
func (s *Service) GetProduct(
	ctx context.Context,
	req *catalogv1.GetProductRequest,
) (*catalogv1.GetProductResponse, error) {
	sku := req.GetSku()
	if sku == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, "sku is required")
	}

	key := cache.ProductKey(sku)
	if p, ok := cache.Get[Product](ctx, s.cache, key); ok {
		return &catalogv1.GetProductResponse{Product: toProto(p)}, nil
	}

	p, err := s.store.GetProduct(ctx, sku)
	if errors.Is(err, ErrNotFound) {
		return nil, connect.Errorf(connect.CodeNotFound, "product %s not found", sku).
			WithCause(err)
	}
	if err != nil {
		return nil, err
	}

	cache.Set(ctx, s.cache, key, p)
	return &catalogv1.GetProductResponse{Product: toProto(p)}, nil
}

// ListProducts returns a page of the catalog. Deliberately not cached: the
// filter space is unbounded, so caching pages would mostly evict the product
// cards that actually get reused.
func (s *Service) ListProducts(
	ctx context.Context,
	req *catalogv1.ListProductsRequest,
) (*catalogv1.ListProductsResponse, error) {
	page := req.GetPage()
	limit := int(page.GetLimit())
	if limit <= 0 {
		limit = 50
	}

	products, err := s.store.ListProducts(ctx, ListFilter{
		Category:  req.GetCategory(),
		NameQuery: req.GetNameQuery(),
		Limit:     limit + 1, // one extra row answers "is there more"
		Cursor:    page.GetCursor(),
	})
	if err != nil {
		return nil, err
	}

	hasMore := len(products) > limit
	if hasMore {
		products = products[:limit]
	}

	out := make([]*catalogv1.Product, 0, len(products))
	for _, p := range products {
		out = append(out, toProto(p))
	}

	info := &commonv1.PageInfo{HasMore: hasMore}
	if hasMore && len(products) > 0 {
		info.NextCursor = products[len(products)-1].SKU
	}

	return &catalogv1.ListProductsResponse{
		Products: out,
		PageInfo: info,
	}, nil
}

// GetPrices returns customer-specific prices for a basket.
//
// This is the single place where a special condition turns into a number.
// orders-svc calls it instead of computing the discount itself, so the price
// stored in the order and the price shown in the web UI cannot drift apart.
func (s *Service) GetPrices(
	ctx context.Context,
	req *catalogv1.GetPricesRequest,
) (*catalogv1.GetPricesResponse, error) {
	skus := req.GetSkus()
	if len(skus) == 0 {
		return &catalogv1.GetPricesResponse{Prices: map[string]*commonv1.Money{}}, nil
	}
	if len(skus) > maxSKUsPerRequest {
		return nil, connect.Errorf(connect.CodeInvalidArgument,
			"at most %d SKUs per request, got %d", maxSKUsPerRequest, len(skus))
	}

	customerID := req.GetCustomerId()
	discountBP, err := s.store.CustomerDiscount(ctx, customerID)
	if err != nil {
		return nil, err
	}

	products, err := s.store.GetProducts(ctx, skus)
	if err != nil {
		return nil, err
	}

	prices := make(map[string]*commonv1.Money, len(products))
	for sku, p := range products {
		prices[sku] = &commonv1.Money{
			AmountMinor:  ApplyDiscount(p.PriceMinor, discountBP),
			CurrencyCode: currencyRUB,
		}
	}

	if len(prices) != len(skus) {
		missing := make([]string, 0)
		for _, sku := range skus {
			if _, ok := prices[sku]; !ok {
				missing = append(missing, sku)
			}
		}
		s.log.WarnContext(ctx, "prices requested for unknown SKUs",
			slog.Any("skus", missing), slog.String("customer_id", customerID))
	}

	return &catalogv1.GetPricesResponse{Prices: prices}, nil
}

const (
	currencyRUB = "RUB"
	// maxSKUsPerRequest bounds a pricing call. One order has at most a few
	// hundred lines; the limit keeps a single request from turning into a
	// full catalog scan.
	maxSKUsPerRequest = 500
)

func toProto(p Product) *catalogv1.Product {
	return &catalogv1.Product{
		Sku:      p.SKU,
		Name:     p.Name,
		Category: p.Category,
		Price:    &commonv1.Money{AmountMinor: p.PriceMinor, CurrencyCode: currencyRUB},
		Cost:     &commonv1.Money{AmountMinor: p.CostMinor, CurrencyCode: currencyRUB},
		Unit:     p.Unit,
		IsActive: p.IsActive,
	}
}

// GetProducts returns several products in one call. orders-svc uses it to get
// category and cost for every line of an order without N round trips.
func (s *Service) GetProducts(
	ctx context.Context,
	req *catalogv1.GetProductsRequest,
) (*catalogv1.GetProductsResponse, error) {
	skus := req.GetSkus()
	if len(skus) == 0 {
		return &catalogv1.GetProductsResponse{
			Products: map[string]*catalogv1.Product{},
		}, nil
	}
	if len(skus) > maxSKUsPerRequest {
		return nil, connect.Errorf(connect.CodeInvalidArgument,
			"at most %d SKUs per request, got %d", maxSKUsPerRequest, len(skus))
	}

	products, err := s.store.GetProducts(ctx, skus)
	if err != nil {
		return nil, err
	}

	out := make(map[string]*catalogv1.Product, len(products))
	for sku, p := range products {
		out[sku] = toProto(p)
	}
	return &catalogv1.GetProductsResponse{Products: out}, nil
}
