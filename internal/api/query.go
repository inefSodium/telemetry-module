package api

import (
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"time"

	"telemetry/internal/model"
	"telemetry/internal/store"
)

// handleAggregates проверяет параметры и возвращает сохранённые результаты в JSON или CSV.
func (s *Server) handleAggregates(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()

	// Одинаковые длительности вроде 1m и 60s приводим к одному строковому значению.
	window := q.Get("window")
	if window == "" {
		window = s.eng.Windows()[0]
	} else if duration, err := time.ParseDuration(window); err == nil {
		window = duration.String()
	}
	if !s.eng.IsWindow(window) {
		writeErr(w, http.StatusBadRequest, "неизвестное окно агрегации: "+window)
		return
	}

	// Если клиент не передал границы, выбираем окна, начавшиеся за последний час.
	to := time.Now()
	from := to.Add(-time.Hour)
	var err error
	if v := q.Get("from"); v != "" {
		if from, err = time.Parse(time.RFC3339, v); err != nil {
			writeErr(w, http.StatusBadRequest, "from: ожидается RFC3339")
			return
		}
	}
	if v := q.Get("to"); v != "" {
		if to, err = time.Parse(time.RFC3339, v); err != nil {
			writeErr(w, http.StatusBadRequest, "to: ожидается RFC3339")
			return
		}
	}
	if !from.Before(to) {
		writeErr(w, http.StatusBadRequest, "from должен быть меньше to")
		return
	}

	limit := 10000
	if v := q.Get("limit"); v != "" {
		if limit, err = strconv.Atoi(v); err != nil || limit < 1 || limit > 100000 {
			writeErr(w, http.StatusBadRequest, "limit: целое 1..100000")
			return
		}
	}

	// По умолчанию выдаём JSON, а CSV формируем по явной просьбе клиента.
	format := q.Get("format")
	if format != "" && format != "json" && format != "csv" {
		writeErr(w, http.StatusBadRequest, "format: ожидается json или csv")
		return
	}
	if format == "" {
		format = "json"
	}
	f := store.QueryFilter{
		From: from.UTC(), To: to.UTC(), Window: window,
		SourceID: q.Get("source_id"), Metric: q.Get("metric"), Limit: limit,
	}
	// Кэшируем запросы с небольшим лимитом и короткими фильтрами.
	if limit <= 256 && len(f.SourceID) <= 64 && len(f.Metric) <= 64 {
		size, _ := time.ParseDuration(window)
		if size >= time.Microsecond && size%time.Microsecond == 0 {
			// Округление границ вверх сохраняет набор начал окон в [from, to) и стабилизирует ключ кэша.
			f.From, f.To = bucketCeiling(f.From, size), bucketCeiling(f.To, size)
		}
		// После записи новых агрегатов хранилище меняет ревизию, и запрос получает новый ключ кэша.
		key := aggregateCacheKey{filter: f, format: format, revision: s.st.AggregateRevision()}
		body, err := s.aggregates.load(r.Context(), key, func(ctx context.Context) ([]byte, error) {
			rows, err := s.st.QueryAggregates(ctx, f)
			if err != nil {
				return nil, err
			}
			if format == "csv" {
				var buf bytes.Buffer
				encodeCSV(&buf, rows)
				return buf.Bytes(), nil
			}
			return json.Marshal(aggregateResponse{len(rows), window, rows})
		})
		if err != nil {
			writeErr(w, http.StatusInternalServerError, "ошибка запроса к СУБД")
			return
		}
		aggregateHeaders(w, format)
		_, _ = w.Write(body)
		return
	}
	rows, err := s.st.QueryAggregates(r.Context(), f)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "ошибка запроса к СУБД")
		return
	}
	if format == "csv" {
		aggregateHeaders(w, format)
		encodeCSV(w, rows)
		return
	}
	writeJSON(w, http.StatusOK, aggregateResponse{len(rows), window, rows})
}

// Внешний Count считает строки ответа, а Count каждой строки считает измерения внутри окна.
type aggregateResponse struct {
	Count  int               `json:"count"`
	Window string            `json:"window"`
	Data   []model.Aggregate `json:"data"`
}

// bucketCeiling возвращает ближайшую границу окна не раньше переданного времени.
func bucketCeiling(t time.Time, size time.Duration) time.Time {
	// pgx передаёт значения timestamptz с точностью до микросекунды.
	t = t.Truncate(time.Microsecond)
	floor := t.Truncate(size)
	if t.Equal(floor) {
		return floor
	}
	return floor.Add(size)
}

func aggregateHeaders(w http.ResponseWriter, format string) {
	if format == "csv" {
		w.Header().Set("Content-Type", "text/csv; charset=utf-8")
		w.Header().Set("Content-Disposition", `attachment; filename="aggregates.csv"`)
	} else {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
	}
}

// encodeCSV отдаёт поля агрегата в порядке, заданном заголовком CSV.
func encodeCSV(w io.Writer, rows []model.Aggregate) {
	cw := csv.NewWriter(w)
	defer cw.Flush()
	_ = cw.Write([]string{"window_size", "bucket", "source_id", "metric", "count", "sum", "min", "max", "avg"})
	for _, a := range rows {
		_ = cw.Write([]string{
			a.WindowSize, a.Bucket.UTC().Format(time.RFC3339), a.SourceID, a.Metric,
			strconv.FormatInt(a.Count, 10),
			strconv.FormatFloat(a.Sum, 'f', 6, 64),
			strconv.FormatFloat(a.Min, 'f', 6, 64),
			strconv.FormatFloat(a.Max, 'f', 6, 64),
			strconv.FormatFloat(a.Avg, 'f', 6, 64),
		})
	}
}
