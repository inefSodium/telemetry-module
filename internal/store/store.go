package store

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"telemetry/internal/model"
)

// предоставляет общий пул для фоновой записи и запросов чтения из HTTP API.
type Store struct {
	pool              *pgxpool.Pool // Переиспользуемые соединения с PostgreSQL.
	aggregateRevision atomic.Uint64 // Номер версии агрегатов в ключе кэша чтения.
}

// возвращает номер версии агрегатов для ключа кэша.
func (s *Store) AggregateRevision() uint64 {
	return s.aggregateRevision.Load()
}

// Connect настраивает пул PostgreSQL и возвращает его после успешного выполнения SQL.
func Connect(ctx context.Context, dsn string, maxConns int) (*Store, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("разбор DSN: %w", err)
	}
	cfg.MaxConns = int32(maxConns)

	var pool *pgxpool.Pool
	// При сбое ждём готовности СУБД до исчерпания числа попыток или отмены контекста.
	for attempt := 1; attempt <= 30; attempt++ {
		pool, err = pgxpool.NewWithConfig(ctx, cfg)
		if err == nil {
			// Команда проверяет доступность БД и создаёт служебную таблицу на существующих томах.
			if _, err = pool.Exec(ctx, `CREATE TABLE IF NOT EXISTS telemetry_write_progress (
     writer_id TEXT PRIMARY KEY, batch_no BIGINT NOT NULL
   )`); err == nil {
				return &Store{pool: pool}, nil
			}
			pool.Close()
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(time.Second):
		}
	}
	return nil, fmt.Errorf("СУБД недоступна: %w", err)
}

// Close освобождает соединения после завершения работы HTTP-сервера и воркера.
func (s *Store) Close() { s.pool.Close() }

// Ping проверяет связь с базой для HTTP-метода проверки готовности.
func (s *Store) Ping(ctx context.Context) error { return s.pool.Ping(ctx) }

// WriteBatch сохраняет маркер порции, исходные измерения и агрегаты одной транзакцией.
func (s *Store) WriteBatch(ctx context.Context, writerID string, batchNo int64, raw []model.Metric, aggs []model.Aggregate) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	// Маркер продвигается только вперёд и фиксируется в одной транзакции с данными.
	claimed, err := tx.Exec(ctx, `INSERT INTO telemetry_write_progress (writer_id, batch_no)
  VALUES ($1, $2) ON CONFLICT (writer_id) DO UPDATE SET batch_no = EXCLUDED.batch_no
  WHERE telemetry_write_progress.batch_no < EXCLUDED.batch_no`, writerID, batchNo)
	if err != nil {
		return err
	}
	// Если этот номер уже учтён для воркера, повторная запись данных не нужна.
	if claimed.RowsAffected() == 0 {
		return nil
	}

	// COPY записывает исходные измерения без отдельного INSERT на каждое значение.
	if len(raw) > 0 {
		if _, err = tx.CopyFrom(ctx,
			pgx.Identifier{"metrics_raw"},
			[]string{"ts", "source_id", "metric", "value"},
			pgx.CopyFromSlice(len(raw), func(i int) ([]any, error) {
				m := raw[i]
				return []any{m.TS, m.SourceID, m.Metric, m.Value}, nil
			}),
		); err != nil {
			return fmt.Errorf("COPY metrics_raw: %w", err)
		}
	}

	if len(aggs) > 0 {
		// Объединяем части окна по суммам и количествам, чтобы среднее учитывало все измерения.
		const q = `INSERT INTO metrics_agg
			(window_size, bucket, source_id, metric, cnt, sum_v, min_v, max_v, avg_v)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
			ON CONFLICT (window_size, bucket, source_id, metric) DO UPDATE SET
				cnt = metrics_agg.cnt + EXCLUDED.cnt,
    sum_v = metrics_agg.sum_v + EXCLUDED.sum_v,
    min_v = LEAST(metrics_agg.min_v, EXCLUDED.min_v),
    max_v = GREATEST(metrics_agg.max_v, EXCLUDED.max_v),
    avg_v = (metrics_agg.sum_v + EXCLUDED.sum_v) / (metrics_agg.cnt + EXCLUDED.cnt)`
		// Пакет отправляет обновления готовых окон по одному соединению в текущей транзакции.
		b := &pgx.Batch{}
		for _, a := range aggs {
			b.Queue(q, a.WindowSize, a.Bucket, a.SourceID, a.Metric,
				a.Count, a.Sum, a.Min, a.Max, a.Avg)
		}
		br := tx.SendBatch(ctx, b)
		for range aggs {
			if _, err = br.Exec(); err != nil {
				br.Close()
				return fmt.Errorf("upsert metrics_agg: %w", err)
			}
		}
		if err = br.Close(); err != nil {
			return err
		}
	}
	err = tx.Commit(ctx)
	if len(aggs) > 0 {
		// Меняем ревизию и при ошибке COMMIT, поскольку транзакция могла сохраниться без подтверждения.
		s.aggregateRevision.Add(1)
	}
	return err
}

// QueryFilter задаёт диапазон по началу окна, длительность и необязательные фильтры.
type QueryFilter struct {
	From, To time.Time
	Window   string
	SourceID string
	Metric   string
	Limit    int
}

// QueryAggregates возвращает сохранённые строки агрегатов, начиная с самых новых окон.
func (s *Store) QueryAggregates(ctx context.Context, f QueryFilter) ([]model.Aggregate, error) {
	var (
		sb   strings.Builder
		args []any
	)
	// Выбираем начала окон из полуоткрытого диапазона [From, To). Значения фильтров передаём параметрами.
	sb.WriteString(`SELECT window_size, bucket, source_id, metric, cnt, sum_v, min_v, max_v, avg_v
		FROM metrics_agg WHERE bucket >= $1 AND bucket < $2 AND window_size = $3`)
	args = append(args, f.From, f.To, f.Window)

	if f.SourceID != "" {
		args = append(args, f.SourceID)
		fmt.Fprintf(&sb, " AND source_id = $%d", len(args))
	}
	if f.Metric != "" {
		args = append(args, f.Metric)
		fmt.Fprintf(&sb, " AND metric = $%d", len(args))
	}
	args = append(args, f.Limit)
	fmt.Fprintf(&sb, " ORDER BY bucket DESC, source_id, metric LIMIT $%d", len(args))

	rows, err := s.pool.Query(ctx, sb.String(), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]model.Aggregate, 0, min(f.Limit, 256))
	for rows.Next() {
		var a model.Aggregate
		if err := rows.Scan(&a.WindowSize, &a.Bucket, &a.SourceID, &a.Metric,
			&a.Count, &a.Sum, &a.Min, &a.Max, &a.Avg); err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

// LogValidationErrors сохраняет причины отказов отдельно от исходных измерений.
func (s *Store) LogValidationErrors(ctx context.Context, errs []model.ValidationError) error {
	if len(errs) == 0 {
		return nil
	}
	_, err := s.pool.CopyFrom(ctx,
		pgx.Identifier{"validation_errors"},
		[]string{"source_id", "reason", "payload"},
		pgx.CopyFromSlice(len(errs), func(i int) ([]any, error) {
			e := errs[i]
			return []any{e.SourceID, e.Reason, ""}, nil
		}),
	)
	return err
}

// ErrorRow описывает сохранённую ошибку, где время регистрации назначает БД.
type ErrorRow struct {
	TS       time.Time `json:"ts"`
	SourceID string    `json:"source_id"`
	Reason   string    `json:"reason"`
}

// RecentErrors читает историю из БД отдельно от последних ошибок в памяти движка.
func (s *Store) RecentErrors(ctx context.Context, limit int) ([]ErrorRow, error) {
	rows, err := s.pool.Query(ctx,
		`SELECT ts, COALESCE(source_id,''), reason FROM validation_errors
		 ORDER BY ts DESC LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]ErrorRow, 0, limit)
	for rows.Next() {
		var r ErrorRow
		if err := rows.Scan(&r.TS, &r.SourceID, &r.Reason); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// Sources возвращает идентификаторы источников из сохранённых агрегатов.
func (s *Store) Sources(ctx context.Context) ([]string, error) {
	rows, err := s.pool.Query(ctx,
		`SELECT DISTINCT source_id FROM metrics_agg ORDER BY source_id LIMIT 500`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	return out, rows.Err()
}
