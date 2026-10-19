// Package cache wraps Valkey for the catalog read path.
//
// Design note: a cache miss must never fail the request. Every method degrades
// to "not cached" on error and logs it, because an unavailable cache is a
// performance problem, not a correctness one.
package cache

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
)

var tracer = otel.Tracer("pro.bismar/aios/services/pkg/cache")

// Cache is a JSON cache on top of Valkey.
type Cache struct {
	client *redis.Client
	ttl    time.Duration
	log    *slog.Logger
}

// Config describes the connection.
type Config struct {
	Addr     string
	Password string
	DB       int
	TTL      time.Duration
}

// New connects to Valkey. It does not ping: readiness checks do that, and a
// constructor that blocks on a dependency makes startup ordering brittle.
func New(cfg Config, log *slog.Logger) *Cache {
	client := redis.NewClient(&redis.Options{
		Addr:         cfg.Addr,
		Password:     cfg.Password,
		DB:           cfg.DB,
		DialTimeout:  2 * time.Second,
		ReadTimeout:  500 * time.Millisecond,
		WriteTimeout: 500 * time.Millisecond,
		PoolSize:     20,
	})
	return &Cache{client: client, ttl: cfg.TTL, log: log}
}

// Close releases the connection pool.
func (c *Cache) Close() error { return c.client.Close() }

// Ping is used as a readiness check.
func (c *Cache) Ping(ctx context.Context) error {
	if err := c.client.Ping(ctx).Err(); err != nil {
		return fmt.Errorf("valkey: ping: %w", err)
	}
	return nil
}

// Get decodes a cached value. ok=false means "not cached", including on error.
func Get[T any](ctx context.Context, c *Cache, key string) (value T, ok bool) {
	ctx, span := tracer.Start(ctx, "cache.Get")
	defer span.End()
	span.SetAttributes(attribute.String("cache.key", key))

	raw, err := c.client.Get(ctx, key).Bytes()
	switch {
	case errors.Is(err, redis.Nil):
		span.SetAttributes(attribute.Bool("cache.hit", false))
		return value, false
	case err != nil:
		span.SetStatus(codes.Error, err.Error())
		c.log.WarnContext(ctx, "cache read failed, falling through to the database",
			slog.String("key", key), slog.Any("error", err))
		return value, false
	}

	if err := json.Unmarshal(raw, &value); err != nil {
		// A stale shape in the cache is not worth failing the request over:
		// drop the entry and let the caller read through.
		c.log.WarnContext(ctx, "cache value could not be decoded, dropping it",
			slog.String("key", key), slog.Any("error", err))
		_ = c.client.Del(ctx, key).Err()
		return value, false
	}
	span.SetAttributes(attribute.Bool("cache.hit", true))
	return value, true
}

// Set stores a value with the configured TTL.
func Set[T any](ctx context.Context, c *Cache, key string, value T) {
	ctx, span := tracer.Start(ctx, "cache.Set")
	defer span.End()
	span.SetAttributes(attribute.String("cache.key", key))

	raw, err := json.Marshal(value)
	if err != nil {
		span.SetStatus(codes.Error, err.Error())
		c.log.WarnContext(ctx, "cache value could not be encoded",
			slog.String("key", key), slog.Any("error", err))
		return
	}
	if err := c.client.Set(ctx, key, raw, c.ttl).Err(); err != nil {
		span.SetStatus(codes.Error, err.Error())
		c.log.WarnContext(ctx, "cache write failed",
			slog.String("key", key), slog.Any("error", err))
	}
}

// Delete removes keys. Used by the CDC-driven invalidation path: when a product
// row changes, the consumer drops the matching key instead of waiting for TTL.
func (c *Cache) Delete(ctx context.Context, keys ...string) {
	if len(keys) == 0 {
		return
	}
	if err := c.client.Del(ctx, keys...).Err(); err != nil {
		c.log.WarnContext(ctx, "cache invalidation failed",
			slog.Any("keys", keys), slog.Any("error", err))
	}
}

// ProductKey is the cache key for a single product card.
func ProductKey(sku string) string { return "catalog:product:" + sku }

// PriceKey is the cache key for a customer-specific price.
func PriceKey(customerID, sku string) string {
	return "catalog:price:" + customerID + ":" + sku
}
