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

// Stats хранит счётчики приёма, записи и агрегации, доступные из разных горутин.
type Stats struct {
	Accepted     atomic.Int64 // Число записей, поставленных в очередь.
	Rejected     atomic.Int64 // Число записей, отклонённых при проверке.
	Batches      atomic.Int64 // Число запросов к /ingest, включая запросы с неверным JSON.
	Flushed      atomic.Int64 // Число исходных измерений в успешно записанных порциях.
	FlushErrors  atomic.Int64 // Число неудачных попыток записать порцию в СУБД.
	Dropped      atomic.Int64 // Число неудачных попыток передать запись в канал.
	WindowsFlush atomic.Int64 // Число агрегатов, сохранённых при сбросах, включая части окна.
	OpenWindows  atomic.Int64 // Текущее число аккумуляторов в карте открытых окон.
	LastFlushMs  atomic.Int64 // Длительность последней успешной попытки записи в миллисекундах.
	IngestNs     atomic.Int64 // Суммарная длительность успешных постановок в канал в наносекундах.
	IngestCount  atomic.Int64 // Число замеров, по которым считается среднее время постановки в канал.
}

// windowKey отделяет окна разной длительности, источники и метрики даже при одинаковом времени начала.
type windowKey struct {
	size   time.Duration
	bucket time.Time
	source string
	metric string
}

// accumulator хранит статистику окна без массива отдельных значений.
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

// Engine связывает очередь проверенных измерений с фоновой агрегацией и записью порциями.
type Engine struct {
	cfg   *config.Config
	st    batchWriter
	in    chan model.Metric
	Stats Stats

	// Один RWMutex защищает чтение и замену обоих списков источников.
	aclMu   sync.RWMutex
	allowed map[string]bool
	blocked map[string]bool

	// Список длительностей читает воркер, а заменяет административный обработчик.
	windowsMu sync.RWMutex
	windows   []time.Duration

	// Журнал ошибок пополняет обработчик приёма и читает административный API.
	recentMu sync.Mutex
	recent   []model.ValidationError
}

// New создаёт очередь, начальные списки и набор окон до запуска фонового воркера.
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

// toSet хранит каждый идентификатор один раз и позволяет проверить его наличие по ключу.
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
	// Чёрный список имеет приоритет, а пустой белый список допускает остальные источники.
	if e.blocked[sourceID] {
		return false
	}
	return len(e.allowed) == 0 || e.allowed[sourceID]
}

// SetACL заменяет оба списка под одной блокировкой, чтобы читатель видел одну версию правил.
func (e *Engine) SetACL(allowed, blocked []string) {
	e.aclMu.Lock()
	e.allowed, e.blocked = toSet(allowed), toSet(blocked)
	e.aclMu.Unlock()
}

// ACL возвращает новые срезы имён, пока обе карты защищены от изменения.
func (e *Engine) ACL() (allowed, blocked []string) {
	e.aclMu.RLock()
	defer e.aclMu.RUnlock()
	return keys(e.allowed), keys(e.blocked)
}

// keys собирает имена для ответа API без сохранения порядка обхода карты.
func keys(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}

// Windows возвращает длительности в виде строк Go, например 1m0s.
func (e *Engine) Windows() []string {
	e.windowsMu.RLock()
	defer e.windowsMu.RUnlock()
	out := make([]string, 0, len(e.windows))
	for _, w := range e.windows {
		out = append(out, w.String())
	}
	return out
}

// IsWindow проверяет стандартное строковое представление длительности после нормализации в API.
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

// uniqueWindows убирает дубликаты длительностей, чтобы одно измерение не учитывалось дважды.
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

// SetWindows заменяет набор для последующей обработки, не пересчитывая сохранённые данные.
func (e *Engine) SetWindows(ds []time.Duration) {
	e.windowsMu.Lock()
	e.windows = uniqueWindows(ds)
	e.windowsMu.Unlock()
}

// Enqueue передаёт запись в канал, если это можно сделать сразу, иначе возвращает false.
func (e *Engine) Enqueue(m model.Metric) bool {
	start := time.Now()
	select {
	case e.in <- m:
		e.Stats.Accepted.Add(1)
		e.Stats.IngestNs.Add(time.Since(start).Nanoseconds())
		e.Stats.IngestCount.Add(1)
		return true
	// При заполнении канала HTTP-обработчик получит отказ и сообщит клиенту индекс повтора.
	default:
		e.Stats.Dropped.Add(1)
		return false
	}
}

// NoteRejected добавляет ошибки пакета в общий счётчик и хранит последние 200 записей в памяти.
func (e *Engine) NoteRejected(n int, errs []model.ValidationError) {
	e.Stats.Rejected.Add(int64(n))
	e.recentMu.Lock()
	e.recent = append(e.recent, errs...)
	if len(e.recent) > 200 {
		e.recent = e.recent[len(e.recent)-200:]
	}
	e.recentMu.Unlock()
}

// RecentErrors копирует журнал под мьютексом, чтобы вызывающий код получил независимый срез.
func (e *Engine) RecentErrors() []model.ValidationError {
	e.recentMu.Lock()
	defer e.recentMu.Unlock()
	out := make([]model.ValidationError, len(e.recent))
	copy(out, e.recent)
	return out
}

// Run обрабатывает очередь. После отмены контекста дочитывает буфер и пытается записать остаток в пределах времени штатной остановки.
func (e *Engine) Run(ctx context.Context) error {
	// Случайный идентификатор отделяет номера пакетов этого запуска от номеров предыдущих запусков.
	var writerID [16]byte
	if _, err := rand.Read(writerID[:]); err != nil {
		return fmt.Errorf("идентификатор воркера: %w", err)
	}
	writer := hex.EncodeToString(writerID[:])
	// Номер увеличивается на каждую порцию записи и остаётся прежним при её повторе.
	var batchNo int64
	// Карту окон меняет только эта горутина, поэтому ей не нужна отдельная блокировка.
	open := make(map[windowKey]*accumulator)
	// В raw собираются исходные измерения, которые воркер уже забрал из канала.
	raw := make([]model.Metric, 0, e.cfg.Ingest.FlushBatch)
	ticker := time.NewTicker(e.cfg.Ingest.FlushInterval)
	defer ticker.Stop()

	// Контекст воркера отвечает за остановку, а контекст записи даёт время сохранить принятый остаток.
	stopping := ctx.Done()
	writeCtx := context.WithoutCancel(ctx)
	var cancelDrain context.CancelFunc
	defer func() {
		if cancelDrain != nil {
			cancelDrain()
		}
	}()
	// При штатной остановке выходим из обычного цикла и выделяем до 30 секунд на запись остатка.
	beginDrain := func() {
		stopping = nil
		writeCtx, cancelDrain = context.WithTimeout(writeCtx, 30*time.Second)
	}
	flush := func(force bool) error {
		// collect убирает выбранные окна из карты, а их агрегаты остаются в текущей порции до успеха записи.
		aggs := e.collect(open, force)
		if len(raw) == 0 && len(aggs) == 0 {
			return nil
		}
		// Даже при пустом raw порция может содержать готовые агрегаты.
		batchNo++
		for {
			if stopping != nil && ctx.Err() != nil {
				beginDrain()
			}
			start := time.Now()
			// На отдельную попытку записи отводится до 5 секунд в пределах общего срока завершения.
			attempt, cancel := context.WithTimeout(writeCtx, 5*time.Second)
			err := e.st.WriteBatch(attempt, writer, batchNo, raw, aggs)
			cancel()
			if err == nil {
				e.Stats.Flushed.Add(int64(len(raw)))
				e.Stats.WindowsFlush.Add(int64(len(aggs)))
				e.Stats.LastFlushMs.Store(time.Since(start).Milliseconds())
				// После успеха очищаем длину среза, сохраняя его память для следующей порции.
				raw = raw[:0]
				return nil
			}
			// При ошибке оставляем состав порции прежним и ждём следующей попытки.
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

	// Для каждого измерения отдельно сохраняем исходные поля и обновляем статистику окон.
	consume := func(m model.Metric) error {
		e.accumulate(open, m)
		raw = append(raw, m)
		// При достижении лимита карты записываем частичные агрегаты, чтобы освободить память.
		if len(open) >= e.cfg.Aggregation.MaxOpenWindows {
			return flush(true)
		}
		if len(raw) >= e.cfg.Ingest.FlushBatch {
			return flush(false)
		}
		return nil
	}

	// В обычном режиме воркер ждёт измерение, тик сброса или сигнал остановки.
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
	// После остановки дочитываем доступные записи, а при пустом канале сохраняем все накопленные окна.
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

// accumulate обновляет аккумулятор для каждого настроенного размера окна.
func (e *Engine) accumulate(open map[windowKey]*accumulator, m model.Metric) {
	e.windowsMu.RLock()
	// SetWindows заменяет срез целиком, поэтому воркер может обработать запись по считанному набору.
	windows := e.windows
	e.windowsMu.RUnlock()

	// Одно измерение учитывается во всех настроенных интервалах по времени источника.
	for _, w := range windows {
		// Начало окна считаем по времени измерения, независимо от времени чтения очереди.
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

// collect формирует строки агрегатов и переносит их из рабочей карты в порцию записи.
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
		// Следующее измерение за то же окно создаст новую часть, которую SQL объединит с сохранённой.
		delete(open, k)
	}
	e.Stats.OpenWindows.Store(int64(len(open)))
	return out
}

// Snapshot собирает текущие счётчики и состояние очереди для административного API.
func (e *Engine) Snapshot() map[string]any {
	// Делим накопленные наносекунды на число успешных замеров и переводим результат в микросекунды.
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
