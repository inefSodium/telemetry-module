package api

import (
	"net/http"
	"slices"
	"sync"
	"time"
)

// хранит недавние замеры для перцентилей и максимум с момента запуска.
type LatencyMetrics struct {
	mu       sync.Mutex      //для защиты общих данных
	samples  []time.Duration //	массив последних измерений задержки
	maxSize  int
	next     int
	requests uint64
	maximum  time.Duration // максимальная задержка с момента запуска
}

func NewLatencyMetrics(maxSize int) *LatencyMetrics {
	return &LatencyMetrics{samples: make([]time.Duration, 0, maxSize), maxSize: maxSize}
}

// сохранение измерения
func (lm *LatencyMetrics) Observe(d time.Duration) {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	// После заполнения кольцевого буфера новый замер заменяет самый старый.
	if len(lm.samples) < lm.maxSize {
		lm.samples = append(lm.samples, d)
	} else {
		lm.samples[lm.next] = d
		lm.next = (lm.next + 1) % lm.maxSize
	}
	lm.requests++
	if d > lm.maximum {
		lm.maximum = d
	}
}

// расчет статистики
func (lm *LatencyMetrics) Snapshot() map[string]any {
	lm.mu.Lock()
	// Сортируем копию после снятия блокировки, чтобы не задерживать запись новых замеров.
	samples := slices.Clone(lm.samples)
	requests, maximum := lm.requests, lm.maximum
	lm.mu.Unlock()
	slices.Sort(samples)
	// После сортировки берём замер по рангу и переводим длительность в миллисекунды.
	percentile := func(p int) float64 {
		if len(samples) == 0 {
			return 0
		}
		return samples[(len(samples)*p+99)/100-1].Seconds() * 1000
	}
	return map[string]any{
		"requests_total": requests,
		"latency_p50_ms": percentile(50),
		"latency_p95_ms": percentile(95),
		"latency_p99_ms": percentile(99),
		"latency_max_ms": maximum.Seconds() * 1000,
	}
}

// latencyMiddleware измеряет длительность HTTP-обработчика со стороны приложения.
func latencyMiddleware(lm *LatencyMetrics) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()
			next.ServeHTTP(w, r)
			lm.Observe(time.Since(start))
		})
	}
}
