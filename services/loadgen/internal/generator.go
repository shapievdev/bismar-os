// Package internal implements the load generator and its anomaly scenarios.
package internal

import (
	"context"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	catalogv1 "pro.bismar/aios/services/gen/bismar/catalog/v1"
	"pro.bismar/aios/services/gen/bismar/catalog/v1/catalogv1connect"
	commonv1 "pro.bismar/aios/services/gen/bismar/common/v1"
	ordersv1 "pro.bismar/aios/services/gen/bismar/orders/v1"
	"pro.bismar/aios/services/gen/bismar/orders/v1/ordersv1connect"
)

// Scenario selects what kind of traffic to produce.
type Scenario string

// Scenarios. Each one exists to make a specific downstream assertion possible:
// `stock-drop` and `negative-stock` are what smoke-stream checks for in
// alerts.stock, and `burst` is what smoke-stream restarts the TaskManager under.
const (
	// ScenarioNormal is steady background traffic with realistic basket sizes.
	ScenarioNormal Scenario = "normal"
	// ScenarioStockDrop concentrates large orders on a few SKUs so their stock
	// falls sharply within one Flink window.
	ScenarioStockDrop Scenario = "stock-drop"
	// ScenarioNegativeStock deliberately over-orders a SKU to produce the
	// "negative stock" anomaly. Reservations are rejected, which is the point:
	// the alert must fire on the stock signal, not on the order.
	ScenarioNegativeStock Scenario = "negative-stock"
	// ScenarioBurst ramps the rate up for a short window to check exactly-once
	// behaviour under load.
	ScenarioBurst Scenario = "burst"
)

// Valid reports whether s is a known scenario.
func (s Scenario) Valid() bool {
	switch s {
	case ScenarioNormal, ScenarioStockDrop, ScenarioNegativeStock, ScenarioBurst:
		return true
	default:
		return false
	}
}

// Config configures a run.
type Config struct {
	Scenario Scenario
	RPS      float64
	Duration time.Duration
	// Warehouse the orders are placed against.
	WarehouseID string
}

// Stats is the outcome of a run, printed at the end and asserted by the smoke
// tests.
type Stats struct {
	Attempted  atomic.Int64
	Created    atomic.Int64
	Rejected   atomic.Int64
	Failed     atomic.Int64
	TotalMinor atomic.Int64
}

// Generator produces orders through api-gateway.
type Generator struct {
	orders   ordersv1connect.OrderServiceClient
	catalog  catalogv1connect.CatalogServiceClient
	tokens   TokenSource
	log      *slog.Logger
	cfg      Config
	rng      *rand.Rand
	skus     []string
	custs    []string
	stats    Stats
	initOnce sync.Once
}

// TokenSource supplies a bearer token for a given demo user.
type TokenSource interface {
	Token(ctx context.Context, username string) (string, error)
}

// NewGenerator builds the generator.
func NewGenerator(
	orders ordersv1connect.OrderServiceClient,
	catalog catalogv1connect.CatalogServiceClient,
	tokens TokenSource,
	cfg Config,
	log *slog.Logger,
) *Generator {
	if cfg.RPS <= 0 {
		cfg.RPS = 1
	}
	if cfg.Duration <= 0 {
		cfg.Duration = time.Minute
	}
	if cfg.WarehouseID == "" {
		cfg.WarehouseID = "WH-001"
	}
	return &Generator{
		orders:  orders,
		catalog: catalog,
		tokens:  tokens,
		cfg:     cfg,
		log:     log,
		// Seeded deterministically: a reproducible run is worth more than a
		// different random walk on every invocation when you are chasing a
		// duplicate in a mart.
		rng: rand.New(rand.NewPCG(20261019, uint64(cfg.RPS*1000))),
	}
}

// Run generates traffic until the duration elapses or the context is cancelled.
func (g *Generator) Run(ctx context.Context) (*Stats, error) {
	if !g.cfg.Scenario.Valid() {
		return nil, fmt.Errorf("loadgen: unknown scenario %q", g.cfg.Scenario)
	}
	if err := g.loadReferenceData(ctx); err != nil {
		return nil, err
	}

	rps := g.cfg.RPS
	if g.cfg.Scenario == ScenarioBurst {
		rps *= 5
		g.log.Info("burst scenario: multiplying the rate by five",
			slog.Float64("effective_rps", rps))
	}

	interval := time.Duration(float64(time.Second) / rps)
	deadline := time.Now().Add(g.cfg.Duration)

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	var wg sync.WaitGroup
	// Bound in-flight requests: at high RPS an unbounded fan-out would measure
	// the generator's own contention rather than the platform's throughput.
	sem := make(chan struct{}, 32)

	g.log.Info("loadgen started",
		slog.String("scenario", string(g.cfg.Scenario)),
		slog.Float64("rps", rps),
		slog.Duration("duration", g.cfg.Duration))

loop:
	for {
		select {
		case <-ctx.Done():
			break loop
		case <-ticker.C:
			if time.Now().After(deadline) {
				break loop
			}
			sem <- struct{}{}
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer func() { <-sem }()
				g.placeOrder(ctx)
			}()
		}
	}

	wg.Wait()

	g.log.Info("loadgen finished",
		slog.Int64("attempted", g.stats.Attempted.Load()),
		slog.Int64("created", g.stats.Created.Load()),
		slog.Int64("rejected", g.stats.Rejected.Load()),
		slog.Int64("failed", g.stats.Failed.Load()),
		slog.Int64("total_minor", g.stats.TotalMinor.Load()))

	return &g.stats, nil
}

// loadReferenceData fetches SKUs and customers once per run.
func (g *Generator) loadReferenceData(ctx context.Context) error {
	var err error
	g.initOnce.Do(func() {
		authCtx, tokenErr := g.authorize(ctx, "manager1")
		if tokenErr != nil {
			err = tokenErr
			return
		}

		resp, listErr := g.catalog.ListProducts(authCtx, &catalogv1.ListProductsRequest{
			Page: &commonv1.Page{Limit: 200},
		})
		if listErr != nil {
			err = fmt.Errorf("loadgen: list products: %w", listErr)
			return
		}
		for _, p := range resp.GetProducts() {
			g.skus = append(g.skus, p.GetSku())
		}
		if len(g.skus) == 0 {
			err = fmt.Errorf("loadgen: catalog is empty; run `make seed` first")
			return
		}

		// Customers are derived from the manager's own order history rather
		// than a dedicated RPC: a sales manager may only order for their own
		// customers, so this guarantees the generator stays within the rules.
		orders, listErr := g.orders.ListOrders(authCtx, &ordersv1.ListOrdersRequest{
			Page: &commonv1.Page{Limit: 100},
		})
		if listErr != nil {
			err = fmt.Errorf("loadgen: list orders: %w", listErr)
			return
		}
		seen := make(map[string]struct{})
		for _, o := range orders.GetOrders() {
			if _, ok := seen[o.GetCustomerId()]; ok {
				continue
			}
			seen[o.GetCustomerId()] = struct{}{}
			g.custs = append(g.custs, o.GetCustomerId())
		}
		if len(g.custs) == 0 {
			err = fmt.Errorf(
				"loadgen: no customers visible to manager1; run `make seed` first")
			return
		}

		g.log.Info("reference data loaded",
			slog.Int("skus", len(g.skus)),
			slog.Int("customers", len(g.custs)))
	})
	return err
}

func (g *Generator) placeOrder(ctx context.Context) {
	g.stats.Attempted.Add(1)

	authCtx, err := g.authorize(ctx, "manager1")
	if err != nil {
		g.stats.Failed.Add(1)
		g.log.ErrorContext(ctx, "could not get a token", slog.Any("error", err))
		return
	}

	lines := g.buildLines()
	resp, err := g.orders.CreateOrder(authCtx, &ordersv1.CreateOrderRequest{
		CustomerId:  g.custs[g.rng.IntN(len(g.custs))],
		WarehouseId: g.cfg.WarehouseID,
		Lines:       lines,
		// Unique per attempt: the generator wants new orders, not idempotent
		// replays of one.
		IdempotencyKey: fmt.Sprintf("loadgen-%s-%d-%d",
			g.cfg.Scenario, time.Now().UnixNano(), g.rng.Int64()),
	})
	if err != nil {
		// A rejection ("not enough stock") is an expected outcome in the
		// anomaly scenarios, so it is counted separately from a real failure.
		if isBusinessRejection(err) {
			g.stats.Rejected.Add(1)
			return
		}
		g.stats.Failed.Add(1)
		g.log.ErrorContext(ctx, "create order failed", slog.Any("error", err))
		return
	}

	g.stats.Created.Add(1)
	g.stats.TotalMinor.Add(resp.GetOrder().GetTotal().GetAmountMinor())
}

// buildLines shapes the basket according to the scenario.
func (g *Generator) buildLines() []*ordersv1.CreateOrderLine {
	switch g.cfg.Scenario {
	case ScenarioStockDrop:
		// Hammer the first few SKUs with large quantities: the point is a steep
		// drop inside one Flink window, which is what stock-anomalies detects.
		hot := g.skus
		if len(hot) > 5 {
			hot = hot[:5]
		}
		lines := make([]*ordersv1.CreateOrderLine, 0, len(hot))
		for _, sku := range hot {
			lines = append(lines, &ordersv1.CreateOrderLine{
				Sku:      sku,
				Quantity: int64(50 + g.rng.IntN(150)),
			})
		}
		return lines

	case ScenarioNegativeStock:
		// A quantity far beyond any plausible stock level. The reservation is
		// refused, and the alert is expected to come from the stock signal.
		return []*ordersv1.CreateOrderLine{{
			Sku:      g.skus[0],
			Quantity: 1_000_000,
		}}

	case ScenarioBurst, ScenarioNormal:
		fallthrough
	default:
		n := 1 + g.rng.IntN(5)
		lines := make([]*ordersv1.CreateOrderLine, 0, n)
		used := make(map[string]struct{}, n)
		for len(lines) < n {
			sku := g.skus[g.rng.IntN(len(g.skus))]
			if _, ok := used[sku]; ok {
				continue
			}
			used[sku] = struct{}{}
			lines = append(lines, &ordersv1.CreateOrderLine{
				Sku:      sku,
				Quantity: int64(1 + g.rng.IntN(20)),
			})
		}
		return lines
	}
}
