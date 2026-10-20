// Command ledger-bench измеряет пропускную способность записи журнала
// движений остатков.
//
// Смысл бенчмарка — не «какая БД быстрее», а сравнение двух реализаций
// ОДНОГО интерфейса (stock-svc/internal/ledger) на идентичной нагрузке.
// Меняется только хранилище; форма данных, батчи и вызовы те же.
// Что бенчмарк не измеряет — описано в scripts/bench-ledger.sh.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"sort"
	"time"

	"github.com/google/uuid"

	"pro.bismar/aios/services/pkg/config"
	"pro.bismar/aios/services/pkg/ledger"
	"pro.bismar/aios/services/pkg/logging"
	"pro.bismar/aios/services/pkg/pg"
)

func main() {
	if err := run(); err != nil {
		slog.Error("ledger-bench failed", slog.Any("error", err))
		os.Exit(1)
	}
}

func run() error {
	ctx := context.Background()
	log := logging.New("ledger-bench", config.String("LOG_LEVEL", "info"), "text")

	backend := config.String("STOCK_LEDGER_BACKEND", "postgres")
	total := config.Int("BENCH_MOVEMENTS", 5000)
	batchSize := config.Int("BENCH_BATCH", 100)
	if batchSize <= 0 {
		batchSize = 1
	}

	journal, pool, err := openLedger(ctx, backend, log)
	if err != nil {
		return err
	}
	defer func() {
		_ = journal.Close()
		if pool != nil {
			pool.Close()
		}
	}()

	// Прогрев: первая запись включает установку соединения, подготовку
	// запроса и, для YDB, создание сессии. Без прогрева первый батч
	// измеряет инфраструктуру, а не запись.
	warmup := makeBatch(10)
	if err := journal.Append(ctx, warmup...); err != nil {
		return fmt.Errorf("прогрев не удался: %w", err)
	}

	log.Info("начинаю бенчмарк",
		slog.String("backend", journal.Backend()),
		slog.Int("movements", total),
		slog.Int("batch", batchSize))

	latencies := make([]time.Duration, 0, total/batchSize+1)
	written := 0
	start := time.Now()

	for written < total {
		size := batchSize
		if remaining := total - written; remaining < size {
			size = remaining
		}
		batch := makeBatch(size)

		batchStart := time.Now()
		if err := journal.Append(ctx, batch...); err != nil {
			return fmt.Errorf("запись батча на позиции %d: %w", written, err)
		}
		latencies = append(latencies, time.Since(batchStart))
		written += size
	}

	elapsed := time.Since(start)
	report(log, journal.Backend(), written, batchSize, elapsed, latencies)

	// Чтение: журнал читают запросом «последние N по SKU», и его
	// стоимость важна не меньше записи.
	readStart := time.Now()
	movements, err := journal.List(ctx, ledger.Query{SKU: benchSKU, Limit: 100})
	if err != nil {
		return fmt.Errorf("чтение журнала: %w", err)
	}
	log.Info("чтение последних 100 движений по SKU",
		slog.Duration("elapsed", time.Since(readStart)),
		slog.Int("rows", len(movements)))

	return nil
}

const (
	benchSKU         = "SKU-BENCH-0001"
	benchWarehouseID = "WH-BENCH"
)

func openLedger(
	ctx context.Context,
	backend string,
	log *slog.Logger,
) (ledger.Ledger, *pg.Pool, error) {
	switch backend {
	case "postgres":
		pool, err := pg.Open(ctx, pg.Config{
			DSN:      config.LoadPostgres().DSN(),
			MaxConns: int32(config.Int("PG_MAX_CONNS", 10)),
		}, log)
		if err != nil {
			return nil, nil, err
		}
		return ledger.NewPostgres(pool), pool, nil

	case "ydb":
		journal, err := ledger.NewYDB(ctx, ledger.YDBConfig{
			Endpoint: config.MustString("YDB_ENDPOINT"),
			Database: config.String("YDB_DATABASE", "/local"),
		}, log)
		if err != nil {
			return nil, nil, err
		}
		return journal, nil, nil

	default:
		return nil, nil, fmt.Errorf(
			"неизвестный бэкенд %q (нужен postgres или ydb)", backend)
	}
}

func makeBatch(size int) []ledger.Movement {
	now := time.Now().UTC()
	batch := make([]ledger.Movement, 0, size)
	for i := range size {
		batch = append(batch, ledger.Movement{
			MovementID:  uuid.NewString(),
			WarehouseID: benchWarehouseID,
			SKU:         benchSKU,
			Type:        ledger.MovementShipment,
			Quantity:    -1,
			OrderID:     "ORD-BENCH",
			// Разные метки времени в батче: одинаковые значения в ключе
			// сортировки YDB дали бы нереалистично плотную запись
			// в одну точку диапазона.
			OccurredAt: now.Add(time.Duration(i) * time.Microsecond),
		})
	}
	return batch
}

func report(
	log *slog.Logger,
	backend string,
	written, batchSize int,
	elapsed time.Duration,
	latencies []time.Duration,
) {
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })

	percentile := func(p float64) time.Duration {
		if len(latencies) == 0 {
			return 0
		}
		idx := int(float64(len(latencies)-1) * p)
		return latencies[idx]
	}

	throughput := float64(written) / elapsed.Seconds()

	// Вывод в стабильном формате: scripts/bench-ledger.sh и smoke-ydb
	// разбирают именно эту строку.
	fmt.Printf(
		"bench_result backend=%s movements=%d batch=%d elapsed_ms=%d "+
			"throughput_per_sec=%.0f p50_ms=%.1f p95_ms=%.1f p99_ms=%.1f\n",
		backend, written, batchSize, elapsed.Milliseconds(), throughput,
		float64(percentile(0.50).Microseconds())/1000,
		float64(percentile(0.95).Microseconds())/1000,
		float64(percentile(0.99).Microseconds())/1000,
	)

	log.Info("бенчмарк завершён",
		slog.String("backend", backend),
		slog.Int("movements", written),
		slog.Duration("elapsed", elapsed),
		slog.Float64("movements_per_sec", throughput))
}
