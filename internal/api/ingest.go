package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"math"
	"net/http"
	"regexp"
	"time"

	"telemetry/internal/model"
)

// Один шаблон используется для идентификатора источника и имени метрики.
var idRe = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:-]{0,63}$`)

// readJSON читает один JSON-документ и отклоняет лишние данные после него.
func readJSON(r io.Reader, dst any) error {
	dec := json.NewDecoder(r)
	if err := dec.Decode(dst); err != nil {
		return err
	}
	// После первого объекта допускается только конец потока, включая пробельный хвост.
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		if err != nil {
			return err
		}
		return errors.New("после JSON-документа есть дополнительные данные")
	}
	return nil
}

// handleIngest ограничивает размер тела, читает JSON и передаёт измерения общему обработчику.
func (s *Server) handleIngest(w http.ResponseWriter, r *http.Request) {
	s.eng.Stats.Batches.Add(1) // Учитываем запрос ещё до проверки тела.
	var batch model.Batch
	if err := readJSON(http.MaxBytesReader(w, r.Body, s.cfg.Server.MaxBodyBytes), &batch); err != nil {
		var size *http.MaxBytesError
		if errors.As(err, &size) {
			writeErr(w, http.StatusRequestEntityTooLarge, "превышен размер тела запроса")
			return
		}
		writeErr(w, http.StatusBadRequest, "некорректный JSON: "+err.Error())
		return
	}
	s.acceptBatch(w, r, batch.Metrics, nil)
}

// acceptBatch обрабатывает записи по порядку и сохраняет их исходные индексы в ответе.
func (s *Server) acceptBatch(w http.ResponseWriter, r *http.Request, metrics []model.Incoming, parseErrors map[int]string) {
	if len(metrics) == 0 {
		writeErr(w, http.StatusBadRequest, "пустой пакет: поле metrics обязательно")
		return
	}
	// Лимит числа измерений действует отдельно от лимита размера тела HTTP-запроса.
	if len(metrics) > s.cfg.Ingest.MaxBatchItems {
		writeErr(w, http.StatusRequestEntityTooLarge, "превышен размер пакета")
		return
	}
	now := time.Now()
	// Индекс конца пакета означает, что повтор с конкретной записи пока не требуется.
	accepted, nextIndex := 0, len(metrics)
	var errs []model.ValidationError
	for i, in := range metrics {
		// Импорт CSV может передать ошибку разбора строки, а для обычного JSON карта пуста.
		reason := parseErrors[i]
		var m model.Metric
		if reason == "" {
			m, reason = s.validate(in, now)
		}
		if reason != "" {
			source := in.SourceID
			if !idRe.MatchString(source) {
				source = ""
			}
			// В журнале сохраняем индекс записи и причину, а идентификатор источника добавляем только при корректном формате.
			errs = append(errs, model.ValidationError{Index: i, SourceID: source, Reason: reason})
			continue
		}
		// При переполнении возвращаем индекс первой необработанной записи для повтора остатка пакета.
		if !s.eng.Enqueue(m) {
			nextIndex = i
			break
		}
		accepted++
	}

	resp := map[string]any{"accepted": accepted, "rejected": len(errs), "total": len(metrics)}
	if len(errs) > 0 {
		// Обновляем журнал в памяти и отдельно пытаемся сохранить причины в СУБД до ответа.
		s.eng.NoteRejected(len(errs), errs)
		if s.st != nil {
			ctx, cancel := context.WithTimeout(r.Context(), 100*time.Millisecond)
			err := s.st.LogValidationErrors(ctx, errs)
			cancel()
			if err != nil {
				log.Printf("запись журнала валидации: %v", err)
			}
		}
		// Счётчик отражает все ошибки, а ответ содержит подробности только о первых 20.
		resp["errors"] = errs[:min(len(errs), 20)]
	}

	// Статус 202 подтверждает постановку записей в очередь. Фоновая запись в СУБД может быть ещё не завершена.
	code := http.StatusAccepted
	if nextIndex < len(metrics) {
		code = http.StatusServiceUnavailable
		w.Header().Set("Retry-After", "1")
		resp["error"] = "буфер переполнен; повторите отправку начиная с next_index"
		resp["next_index"] = nextIndex
	} else if accepted == 0 {
		code = http.StatusBadRequest
	}
	writeJSON(w, code, resp)
}

// validate возвращает проверенное измерение и пустую строку либо первую причину отклонения.
func (s *Server) validate(in model.Incoming, now time.Time) (model.Metric, string) {
	if !idRe.MatchString(in.SourceID) {
		return model.Metric{}, "source_id: обязателен, 1..64 символа [A-Za-z0-9._:-]"
	}
	if !s.eng.Allowed(in.SourceID) {
		return model.Metric{}, "source_id: источник заблокирован или отсутствует в белом списке"
	}
	if !idRe.MatchString(in.Metric) {
		return model.Metric{}, "metric: обязателен, 1..64 символа [A-Za-z0-9._:-]"
	}
	// Проверяем наличие числа до разыменования указателя, чтобы принять явно переданный ноль.
	if in.Value == nil {
		return model.Metric{}, "value: обязательное числовое поле"
	}
	if math.IsNaN(*in.Value) || math.IsInf(*in.Value, 0) {
		return model.Metric{}, "value: NaN/Inf недопустимы"
	}

	// Без метки источника используем одно серверное время для всех записей пакета.
	ts := now
	if in.TS != nil {
		// Переданную метку переводим в UTC и сверяем с допустимым отклонением от времени сервера.
		ts = time.UnixMilli(*in.TS).UTC()
		if ts.After(now.Add(s.cfg.Ingest.MaxSkewFuture)) {
			return model.Metric{}, "ts: метка времени в будущем"
		}
		if ts.Before(now.Add(-s.cfg.Ingest.MaxSkewPast)) {
			return model.Metric{}, "ts: метка времени слишком старая"
		}
	}
	return model.Metric{TS: ts.UTC(), SourceID: in.SourceID, Metric: in.Metric, Value: *in.Value}, ""
}
