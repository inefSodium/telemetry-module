package agg

import (
	"context"
	"errors"
	"testing"
	"time"

	"telemetry/internal/config"
	"telemetry/internal/model"
)

// Проверяем количество, сумму и экстремумы аккумулятора на известном ряду.
func TestAccumulator(t *testing.T) {
	acc := &accumulator{}
	acc.add(10.0)
	acc.add(20.0)
	acc.add(30.0)

	if acc.cnt != 3 {
		t.Errorf("ожидалось cnt=3, получено %d", acc.cnt)
	}
	if acc.sum != 60.0 {
		t.Errorf("ожидалось sum=60.0, получено %f", acc.sum)
	}
	if acc.min != 10.0 {
		t.Errorf("ожидалось min=10.0, получено %f", acc.min)
	}
	if acc.max != 30.0 {
		t.Errorf("ожидалось max=30.0, получено %f", acc.max)
	}
}

func TestEngineEnqueue(t *testing.T) {
	cfg := config.Default()
	cfg.Ingest.BufferSize = 100
	eng := New(cfg, nil)

	m := model.Metric{
		TS:       time.Now(),
		SourceID: "sensor-01",
		Metric:   "cpu",
		Value:    42.5,
	}

	if !eng.Enqueue(m) {
		t.Error("Enqueue должен вернуть true при непустом буфере")
	}
	if eng.Stats.Accepted.Load() != 1 {
		t.Errorf("ожидалось accepted=1, получено %d", eng.Stats.Accepted.Load())
	}
}

// Проверяем пустые списки, ограничение по белому списку и блокировку по чёрному.
func TestEngineACL(t *testing.T) {
	cfg := config.Default()
	eng := New(cfg, nil)

	if !eng.Allowed("sensor-01") {
		t.Error("sensor-01 должен быть разрешён по умолчанию")
	}

	eng.SetACL([]string{"sensor-01"}, nil)
	if !eng.Allowed("sensor-01") {
		t.Error("sensor-01 должен быть в белом списке")
	}
	if eng.Allowed("sensor-02") {
		t.Error("sensor-02 не должен быть в белом списке")
	}

	eng.SetACL(nil, []string{"sensor-01"})
	if eng.Allowed("sensor-01") {
		t.Error("sensor-01 должен быть в чёрном списке")
	}
}

func TestEngineWindows(t *testing.T) {
	cfg := config.Default()
	eng := New(cfg, nil)

	windows := eng.Windows()
	if len(windows) != 3 {
		t.Errorf("ожидалось 3 окна, получено %d", len(windows))
	}
	if !eng.IsWindow("1m0s") {
		t.Error("окно 1m0s должно существовать")
	}
	if eng.IsWindow("999s") {
		t.Error("окно 999s не должно существовать")
	}

	eng.SetWindows([]time.Duration{10 * time.Second, time.Minute})
	windows = eng.Windows()
	if len(windows) != 2 {
		t.Errorf("ожидалось 2 окна после обновления, получено %d", len(windows))
	}
}

// Тестовая функция реализует batchWriter без подключения к настоящей СУБД.
type testWriter func(context.Context, string, int64, []model.Metric, []model.Aggregate) error

func (w testWriter) WriteBatch(ctx context.Context, id string, seq int64, raw []model.Metric, aggs []model.Aggregate) error {
	return w(ctx, id, seq, raw, aggs)
}

func TestRunRetriesSameBatchAndDrainsRaw(t *testing.T) {
	cfg := config.Default()
	cfg.Ingest.FlushInterval = time.Millisecond
	cfg.Aggregation.Windows = []time.Duration{time.Minute}
	var firstID string
	attempts := 0
	writer := testWriter(func(_ context.Context, id string, seq int64, raw []model.Metric, aggs []model.Aggregate) error {
		attempts++
		if attempts == 1 {
			firstID = id
		}
		// При повторе должны сохраниться номер, идентификатор и значения уже собранного пакета.
		if id != firstID || seq != 1 || len(raw) != 2 || len(aggs) != 1 || aggs[0].Count != 2 || aggs[0].Sum != 40 {
			t.Fatalf("повтор изменил пакет: id=%q seq=%d raw=%v aggs=%v", id, seq, raw, aggs)
		}
		if attempts == 1 {
			return errors.New("сбой записи")
		}
		return nil
	})
	eng := New(cfg, writer)
	for _, value := range []float64{12, 28} {
		if !eng.Enqueue(model.Metric{TS: time.Unix(60, 0).UTC(), SourceID: "sensor", Metric: "cpu", Value: value}) {
			t.Fatal("запись не поставлена в очередь")
		}
	}
	// Запускаем воркер с отменённым контекстом, чтобы проверить дочитывание очереди при остановке.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := eng.Run(ctx); err != nil {
		t.Fatal(err)
	}
	if attempts != 2 || eng.Stats.Flushed.Load() != 2 || eng.Stats.FlushErrors.Load() != 1 {
		t.Fatalf("попыток %d, записано %d, ошибок %d", attempts, eng.Stats.Flushed.Load(), eng.Stats.FlushErrors.Load())
	}
}
