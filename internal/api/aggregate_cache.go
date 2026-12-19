package api

import (
	"context"
	"sync"
	"time"

	"telemetry/internal/store"
)

const (
	aggregateCacheTTL   = time.Second //время хранения ответа
	aggregateCacheSlots = 256
	aggregateCacheBytes = 32 << 10
)

// Фильтр, формат и ревизия отделяют разные выборки и версии данных.
type aggregateCacheKey struct {
	filter   store.QueryFilter
	format   string
	revision uint64
}

type aggregateCacheEntry struct {
	body    []byte
	err     error
	expires time.Time
	// Закрытие ready сообщает ожидающим запросам, что тело ответа и ошибка уже заполнены.
	ready chan struct{}
}

type aggregateCache struct {
	mu     sync.Mutex
	values map[aggregateCacheKey]*aggregateCacheEntry
}

// load объединяет одновременные запросы по одному ключу и ненадолго сохраняет небольшие успешные ответы.
func (c *aggregateCache) load(ctx context.Context, key aggregateCacheKey, fetch func(context.Context) ([]byte, error)) ([]byte, error) {
	c.mu.Lock()
	if entry := c.values[key]; entry != nil {
		if entry.expires.IsZero() || time.Now().Before(entry.expires) {
			// Ждём завершения чтения без блокировки кэша для остальных запросов.
			ready := entry.ready
			c.mu.Unlock()
			select {
			case <-ready:
				return entry.body, entry.err
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		delete(c.values, key)
	}
	// При достижении лимита освобождаем место после завершённого чтения или выполняем запрос напрямую.
	if len(c.values) >= aggregateCacheSlots {
		for k, entry := range c.values {
			if !entry.expires.IsZero() {
				delete(c.values, k)
				break
			}
		}
		if len(c.values) >= aggregateCacheSlots {
			c.mu.Unlock()
			return fetch(ctx)
		}
	}
	if c.values == nil {
		c.values = make(map[aggregateCacheKey]*aggregateCacheEntry)
	}
	// Регистрируем чтение под мьютексом, чтобы следующий запрос мог ждать его результат.
	entry := &aggregateCacheEntry{ready: make(chan struct{})}
	c.values[key] = entry
	c.mu.Unlock()

	// Отмена первого запроса не прерывает общее чтение для остальных клиентов.
	queryCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	body, err := fetch(queryCtx)
	cancel()
	c.mu.Lock()
	entry.body, entry.err = body, err
	entry.expires = time.Now().Add(aggregateCacheTTL)
	// Ошибки и большие тела получают текущие ожидающие запросы, но в кэше они не остаются.
	if err != nil || len(body) > aggregateCacheBytes {
		delete(c.values, key)
	}
	close(entry.ready)
	c.mu.Unlock()
	return body, err
}
