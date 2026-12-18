package agg

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"log"
	"sync"
	"sync/atomic"
	"time"

	"telemetry/internal/config"
	"telemetry/internal/model"
)

// Stats — счётчики для панели администратора.
type Stats struct {
	Accepted     atomic.Int64
	Rejected     atomic.Int64
	Batches      atomic.Int64
	Flushed      atomic.Int64
	FlushErrors  atomic.Int64
	Dropped      atomic.Int64
	WindowsFlush atomic.Int64
	OpenWindows  atomic.Int64
	LastFlushMs  atomic.Int64
	IngestNs     atomic.Int64
	IngestCount  atomic.Int64
}

type windowKey struct {
	size   time.Duration
	bucket time.Time
	source string
	metric string
}

type accumulator struct {
	cnt      int64
	sum      float64
	min, max float64
}

func (a *accumulator) add(v float64) {
	// Первое измерение задаёт оба экстремума, даже если его значение отрицательное.
	if a.cnt == 0 {
		a.min, a.max = v, v
	} else {
		if v < a.min {
			a.min = v
		}
		if v > a.max {
			a.max = v
		}
	}
	a.cnt++
	a.sum += v
}

// batchWriter задаёт только операцию записи, чтобы движок можно было тестировать без СУБД.
type batchWriter interface {
	WriteBatch(ctx context.Context, writerID string, batchNo int64, raw []model.Metric, aggregates []model.Aggregate) error
}

// Engine — буферизация + оконная агрегация + пакетная запись.
type Engine struct {
	cfg   *config.Config
	st    batchWriter
	in    chan model.Metric
	Stats Stats

	aclMu   sync.RWMutex
	allowed map[string]bool
	blocked map[string]bool

	windowsMu sync.RWMutex
	windows   []time.Duration

	recentMu sync.Mutex
	recent   []model.ValidationError
}

func New(cfg *config.Config, st batchWriter) *Engine {
	return &Engine{
		cfg:     cfg,
		st:      st,
		in:      make(chan model.Metric, cfg.Ingest.BufferSize),
		allowed: toSet(cfg.Ingest.AllowedSources),
		blocked: toSet(cfg.Ingest.BlockedSources),
		windows: uniqueWindows(cfg.Aggregation.Windows),
	}
}

func toSet(xs []string) map[string]bool {
	m := make(map[string]bool, len(xs))
	for _, x := range xs {
		m[x] = true
	}
	return m
}

func (e *Engine) Allowed(sourceID string) bool {
	e.aclMu.RLock()
	defer e.aclMu.RUnlock()
	// Чёрный список имеет приоритет над белым. Пустой белый список допускает остальные источники.
	if e.blocked[sourceID] {
		return false
	}
	return len(e.allowed) == 0 || e.allowed[sourceID]
}

func (e *Engine) SetACL(allowed, blocked []string) {
	e.aclMu.Lock()
	e.allowed, e.blocked = toSet(allowed), toSet(blocked)
	e.aclMu.Unlock()
}

func (e *Engine) ACL() (allowed, blocked []string) {
	e.aclMu.RLock()
	defer e.aclMu.RUnlock()
	return keys(e.allowed), keys(e.blocked)
}

func keys(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}

func (e *Engine) Windows() []string {
	e.windowsMu.RLock()
	defer e.windowsMu.RUnlock()
	out := make([]string, 0, len(e.windows))
	for _, w := range e.windows {
		out = append(out, w.String())
	}
	return out
}

func (e *Engine) IsWindow(s string) bool {
	e.windowsMu.RLock()
	defer e.windowsMu.RUnlock()
	for _, w := range e.windows {
		if w.String() == s {
			return true
		}
	}
	return false
}

func uniqueWindows(ds []time.Duration) []time.Duration {
	seen := make(map[time.Duration]bool, len(ds))
	out := make([]time.Duration, 0, len(ds))
	for _, d := range ds {
		if !seen[d] {
			out = append(out, d)
			seen[d] = true
		}
	}
	return out
}

func (e *Engine) SetWindows(ds []time.Duration) {
	e.windowsMu.Lock()
	e.windows = uniqueWindows(ds)
	e.windowsMu.Unlock()
}

// Enqueue — неблокирующая постановка в буфер.
func (e *Engine) Enqueue(m model.Metric) bool {
	start := time.Now()
	select {
	case e.in <- m:
		e.Stats.Accepted.Add(1)
		e.Stats.IngestNs.Add(time.Since(start).Nanoseconds())
		e.Stats.IngestCount.Add(1)
		return true
	default:
		e.Stats.Dropped.Add(1)
		return false
	}
}

func (e *Engine) NoteRejected(n int, errs []model.ValidationError) {
	e.Stats.Rejected.Add(int64(n))
	e.recentMu.Lock()
	e.recent = append(e.recent, errs...)
	if len(e.recent) > 200 {
		e.recent = e.recent[len(e.recent)-200:]
	}
	e.recentMu.Unlock()
}

func (e *Engine) RecentErrors() []model.ValidationError {
	e.recentMu.Lock()
	defer e.recentMu.Unlock()
	out := make([]model.ValidationError, len(e.recent))
	copy(out, e.recent)
	return out
}

// Run обрабатывает очередь. После отмены контекста дочитывает буфер
// и пытается записать остаток в пределах времени штатной остановки.
func (e *Engine) Run(ctx context.Context) error {
	var writerID [16]byte
	if _, err := rand.Read(writerID[:]); err != nil {
		return fmt.Errorf("идентификатор воркера: %w", err)
	}
	writer := hex.EncodeToString(writerID[:])
	var batchNo int64
	// Карту окон меняет только эта горутина, поэтому ей не нужна отдельная блокировка.
	open := make(map[windowKey]*accumulator)
	raw := make([]model.Metric, 0, e.cfg.Ingest.FlushBatch)
	ticker := time.NewTicker(e.cfg.Ingest.FlushInterval)
	defer ticker.Stop()

	stopping := ctx.Done()
	writeCtx := context.WithoutCancel(ctx)
	var cancelDrain context.CancelFunc
	defer func() {
		if cancelDrain != nil {
			cancelDrain()
		}
	}()
	beginDrain := func() {
		stopping = nil
		writeCtx, cancelDrain = context.WithTimeout(writeCtx, 30*time.Second)
	}
	flush := func(force bool) error {
		// Передаём окна в неизменяемый пакет. Пока он не записан,
		// воркер не читает новые записи и не перерабатывает уже учтённые.
		aggs := e.collect(open, force)
		if len(raw) == 0 && len(aggs) == 0 {
			return nil
		}
		// Один номер на весь пакет, включая повторы после ошибки записи.
		batchNo++
		for {
			if stopping != nil && ctx.Err() != nil {
				beginDrain()
			}
			start := time.Now()
			attempt, cancel := context.WithTimeout(writeCtx, 5*time.Second)
			err := e.st.WriteBatch(attempt, writer, batchNo, raw, aggs)
			cancel()
			if err == nil {
				e.Stats.Flushed.Add(int64(len(raw)))
				e.Stats.WindowsFlush.Add(int64(len(aggs)))
				e.Stats.LastFlushMs.Store(time.Since(start).Milliseconds())
				raw = raw[:0]
				return nil
			}
			e.Stats.FlushErrors.Add(1)
			log.Printf("сброс в СУБД: %v (записей: %d, окон: %d)", err, len(raw), len(aggs))
			select {
			case <-stopping:
				beginDrain()
			case <-writeCtx.Done():
				return fmt.Errorf("сброс не завершён: %w", err)
			case <-ticker.C:
			}
		}
	}

	consume := func(m model.Metric) error {
		e.accumulate(open, m)
		raw = append(raw, m)
		// При заполнении карты сохраняем частичные результаты. Поздние записи
		// и следующие части того же окна объединяются с ними в базе.
		if len(open) >= e.cfg.Aggregation.MaxOpenWindows {
			return flush(true)
		}
		if len(raw) >= e.cfg.Ingest.FlushBatch {
			return flush(false)
		}
		return nil
	}

	for stopping != nil {
		select {
		case <-stopping:
			beginDrain()
		case m := <-e.in:
			if err := consume(m); err != nil {
				return err
			}
		case <-ticker.C:
			if err := flush(false); err != nil {
				return err
			}
		}
	}
	for {
		select {
		case m := <-e.in:
			if err := consume(m); err != nil {
				return err
			}
		default:
			return flush(true)
		}
	}
}

func (e *Engine) accumulate(open map[windowKey]*accumulator, m model.Metric) {
	e.windowsMu.RLock()
	windows := e.windows
	e.windowsMu.RUnlock()

	// Одно измерение учитывается во всех настроенных интервалах по времени источника.
	for _, w := range windows {
		k := windowKey{size: w, bucket: m.TS.Truncate(w), source: m.SourceID, metric: m.Metric}
		acc, ok := open[k]
		if !ok {
			acc = &accumulator{}
			open[k] = acc
		}
		acc.add(m.Value)
	}
	e.Stats.OpenWindows.Store(int64(len(open)))
}

func (e *Engine) collect(open map[windowKey]*accumulator, force bool) []model.Aggregate {
	now := time.Now()
	var out []model.Aggregate
	for k, acc := range open {
		// После окончания окна оставляем запас времени для запоздавших измерений.
		closed := now.After(k.bucket.Add(k.size + e.cfg.Aggregation.LateArrivalGrace))
		if !closed && !force {
			continue
		}
		out = append(out, model.Aggregate{
			WindowSize: k.size.String(),
			Bucket:     k.bucket,
			SourceID:   k.source,
			Metric:     k.metric,
			Count:      acc.cnt,
			Sum:        acc.sum,
			Min:        acc.min,
			Max:        acc.max,
			Avg:        acc.sum / float64(acc.cnt),
		})
		delete(open, k)
	}
	e.Stats.OpenWindows.Store(int64(len(open)))
	return out
}

func (e *Engine) Snapshot() map[string]any {
	var avgIngestUs float64
	if n := e.Stats.IngestCount.Load(); n > 0 {
		avgIngestUs = float64(e.Stats.IngestNs.Load()) / float64(n) / 1000
	}
	return map[string]any{
		"accepted":        e.Stats.Accepted.Load(),
		"rejected":        e.Stats.Rejected.Load(),
		"flushed":         e.Stats.Flushed.Load(),
		"flush_errors":    e.Stats.FlushErrors.Load(),
		"dropped":         e.Stats.Dropped.Load(),
		"windows_flushed": e.Stats.WindowsFlush.Load(),
		"buffer_len":      len(e.in),
		"buffer_cap":      cap(e.in),
		"open_windows":    e.Stats.OpenWindows.Load(),
		"last_flush_ms":   e.Stats.LastFlushMs.Load(),
		"avg_ingest_us":   fmt.Sprintf("%.2f", avgIngestUs),
		"windows":         e.Windows(),
	}
}
