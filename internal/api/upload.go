package api

import (
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"strconv"
	"strings"

	"telemetry/internal/model"
)

// принимает JSON или CSV и передаёт записи общему обработчику.
func (s *Server) handleUpload(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, 10<<20)
	// Извлекаем поле file из формы, а временные файлы удаляем после обработки
	file, header, err := r.FormFile("file")
	if r.MultipartForm != nil {
		defer r.MultipartForm.RemoveAll()
	}
	if err != nil {
		var size *http.MaxBytesError
		if errors.As(err, &size) {
			writeErr(w, http.StatusRequestEntityTooLarge, "превышен размер запроса") //413
			return
		}
		writeErr(w, http.StatusBadRequest, "файл не загружен: "+err.Error()) //400
		return
	}
	defer file.Close()

	var batch model.Batch
	var invalid map[int]string
	// JSON декодируется в пакет целиком, а CSV сохраняет ошибки разбора по отдельным строкам.
	switch strings.ToLower(filepath.Ext(header.Filename)) {
	case ".json":
		err = readJSON(file, &batch)
	case ".csv":
		batch.Metrics, invalid, err = parseCSV(file, s.cfg.Ingest.MaxBatchItems)
	default:
		writeErr(w, http.StatusBadRequest, "неподдерживаемый формат. Используйте JSON или CSV")
		return
	}
	if err != nil {
		writeErr(w, http.StatusBadRequest, "ошибка чтения файла: "+err.Error()) //400
		return
	}
	// Импорт файлов использует общую проверку и тот же буфер, что и приём запросов от агентов.
	s.acceptBatch(w, r, batch.Metrics, invalid)
}

// parseCSV сохраняет индексы строк с ошибками и оставляет пустую метку для подстановки серверного времени.
func parseCSV(r io.Reader, maxItems int) ([]model.Incoming, map[int]string, error) {
	reader := csv.NewReader(r)
	reader.FieldsPerRecord = -1 //разное колво полей
	var metrics []model.Incoming
	invalid := make(map[int]string)
	for first := true; ; first = false {
		row, err := reader.Read()
		if err == io.EOF {
			return metrics, invalid, nil
		}
		if err != nil {
			return nil, nil, err
		}
		// В первой строке допускается заголовок, а начальная метка UTF-8 удаляется перед проверкой.
		if first {
			row[0] = strings.TrimPrefix(row[0], "\uFEFF")
			if strings.EqualFold(strings.TrimSpace(row[0]), "source_id") && len(row) >= 2 && strings.EqualFold(strings.TrimSpace(row[1]), "metric") {
				continue
			}
		}
		var in model.Incoming
		if len(row) < 3 || len(row) > 4 {
			invalid[len(metrics)] = "в CSV ожидаются source_id, metric, value и необязательная ts"
		} else {
			in.SourceID, in.Metric = strings.TrimSpace(row[0]), strings.TrimSpace(row[1])
			if value, err := strconv.ParseFloat(strings.TrimSpace(row[2]), 64); err == nil {
				in.Value = &value
			} else {
				invalid[len(metrics)] = "value: ожидается числовое значение"
			}
			if len(row) == 4 && strings.TrimSpace(row[3]) != "" {
				if ts, err := strconv.ParseInt(strings.TrimSpace(row[3]), 10, 64); err == nil {
					in.TS = &ts
				} else {
					invalid[len(metrics)] = fmt.Sprintf("ts: ожидается целое число миллисекунд в строке %d", len(metrics)+1)
				}
			}
		}
		// Даже ошибочная строка занимает место в срезе, чтобы индекс ответа указывал на исходную строку.
		metrics = append(metrics, in)
		if len(metrics) > maxItems {
			return metrics, invalid, nil
		}
	}
}
