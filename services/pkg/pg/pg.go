// Package pg opens the pgx pool used to talk to the Citus coordinator.
//
// Citus specifics worth knowing when reading the callers:
//   - every statement the coordinator fans out opens its own connection to each
//     worker, so a large coordinator-side pool multiplies into worker connections.
//     PG_MAX_CONNS defaults to 10 on purpose.
//   - a multi-statement transaction that touches distributed tables becomes a
//     2PC across workers. That is exactly what makes the transactional outbox
//     correct: the local outbox row on the coordinator commits atomically with
//     the distributed order rows.
package pg

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/exaring/otelpgx"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Pool is the application-facing handle.
type Pool struct {
	*pgxpool.Pool
	log *slog.Logger
}

// Config describes the connection.
type Config struct {
	DSN      string
	MaxConns int32
}

// Open creates the pool and verifies it with a ping.
func Open(ctx context.Context, cfg Config, log *slog.Logger) (*Pool, error) {
	pcfg, err := pgxpool.ParseConfig(cfg.DSN)
	if err != nil {
		return nil, fmt.Errorf("pg: parse DSN: %w", err)
	}
	if cfg.MaxConns > 0 {
		pcfg.MaxConns = cfg.MaxConns
	}
	pcfg.MaxConnLifetime = 30 * time.Minute
	pcfg.MaxConnIdleTime = 5 * time.Minute
	pcfg.HealthCheckPeriod = 30 * time.Second

	// Traces every query as a span, so a slow order insert shows up in Tempo
	// next to the gRPC span that caused it.
	pcfg.ConnConfig.Tracer = otelpgx.NewTracer(
		otelpgx.WithIncludeQueryParameters(),
		otelpgx.WithTrimSQLInSpanName(),
	)

	pool, err := pgxpool.NewWithConfig(ctx, pcfg)
	if err != nil {
		return nil, fmt.Errorf("pg: create pool: %w", err)
	}

	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := pool.Ping(pingCtx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("pg: ping: %w", err)
	}

	return &Pool{Pool: pool, log: log}, nil
}

// Ping is used as a readiness check.
func (p *Pool) Ping(ctx context.Context) error {
	if err := p.Pool.Ping(ctx); err != nil {
		return fmt.Errorf("citus: ping: %w", err)
	}
	return nil
}

// InTx runs fn inside a transaction, committing on success and rolling back on
// error or panic.
//
// Serializable is not used: the order write path is append-only plus a bounded
// stock update guarded by a row lock, so read-committed plus the lock is
// sufficient and avoids serialization failures under load.
func (p *Pool) InTx(ctx context.Context, fn func(pgx.Tx) error) error {
	tx, err := p.Pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return fmt.Errorf("pg: begin: %w", err)
	}

	committed := false
	defer func() {
		if committed {
			return
		}
		// Use a fresh context: if ctx is already cancelled the rollback would
		// fail too and the connection would be returned in a broken state.
		rbCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if rbErr := tx.Rollback(rbCtx); rbErr != nil && !isTxClosed(rbErr) {
			p.log.ErrorContext(ctx, "transaction rollback failed", slog.Any("error", rbErr))
		}
	}()

	if err := fn(tx); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("pg: commit: %w", err)
	}
	committed = true
	return nil
}

func isTxClosed(err error) bool {
	return err != nil && err.Error() == pgx.ErrTxClosed.Error()
}
