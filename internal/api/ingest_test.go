package api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"telemetry/internal/agg"
	"telemetry/internal/config"
	"telemetry/internal/model"
)

// Создаём HTTP-запрос в памяти и проверяем ответ без запуска Docker или подключения к БД.
func TestHandleIngest_ValidBatch(t *testing.T) {
	cfg := config.Default()
	eng := agg.New(cfg, nil)
	srv := NewServer(cfg, nil, eng)

	batch := model.Batch{
		Metrics: []model.Incoming{
			{SourceID: "sensor-01", Metric: "cpu", Value: floatPtr(42.5)},
			{SourceID: "sensor-02", Metric: "mem", Value: floatPtr(1024.0)},
		},
	}

	body, _ := json.Marshal(batch)
	req := httptest.NewRequest("POST", "/api/v1/ingest", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()

	srv.handleIngest(w, req)

	if w.Code != http.StatusAccepted {
		t.Errorf("ожидался статус 202, получен %d", w.Code)
	}

	var resp map[string]any
	json.NewDecoder(w.Body).Decode(&resp)
	if resp["accepted"].(float64) != 2 {
		t.Errorf("ожидалось accepted=2, получено %v", resp["accepted"])
	}
}

func TestHandleIngest_InvalidSourceID(t *testing.T) {
	cfg := config.Default()
	eng := agg.New(cfg, nil)
	srv := NewServer(cfg, nil, eng)

	batch := model.Batch{
		Metrics: []model.Incoming{
			{SourceID: "bad id", Metric: "cpu", Value: floatPtr(42.5)},
		},
	}

	body, _ := json.Marshal(batch)
	req := httptest.NewRequest("POST", "/api/v1/ingest", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()

	srv.handleIngest(w, req)

	if w.Code != http.StatusBadRequest {
		t.Errorf("ожидался статус 400, получен %d", w.Code)
	}
}

func TestHandleIngest_EmptyBatch(t *testing.T) {
	cfg := config.Default()
	eng := agg.New(cfg, nil)
	srv := NewServer(cfg, nil, eng)

	batch := model.Batch{Metrics: []model.Incoming{}}
	body, _ := json.Marshal(batch)
	req := httptest.NewRequest("POST", "/api/v1/ingest", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()

	srv.handleIngest(w, req)

	if w.Code != http.StatusBadRequest {
		t.Errorf("ожидался статус 400, получен %d", w.Code)
	}
}

func floatPtr(f float64) *float64 { return &f }

// Оставляем место только для одной записи и проверяем индекс первой корректной записи, не попавшей в очередь.
func TestIngestReportsUnprocessedSuffix(t *testing.T) {
	cfg := config.Default()
	cfg.Ingest.BufferSize = 1
	srv := NewServer(cfg, nil, agg.New(cfg, nil))
	req := httptest.NewRequest(http.MethodPost, "/api/v1/ingest", strings.NewReader(
		`{"metrics":[{"source_id":"bad id","metric":"cpu","value":2},{"source_id":"s","metric":"cpu","value":1},{"source_id":"s","metric":"cpu","value":0}]}`))
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	var result struct {
		Accepted, Rejected int
		NextIndex          int `json:"next_index"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	if rec.Code != 503 || result.Accepted != 1 || result.Rejected != 1 || result.NextIndex != 2 {
		t.Fatalf("HTTP %d: %s", rec.Code, rec.Body.String())
	}
}

// Отдельно проверяем лишний JSON после пакета и превышение размера HTTP-тела.
func TestIngestRejectsTrailingDocumentAndOversizeBody(t *testing.T) {
	cfg := config.Default()
	cfg.Server.MaxBodyBytes = 48
	srv := NewServer(cfg, nil, agg.New(cfg, nil))
	for _, tc := range []struct {
		body   string
		status int
	}{
		{`{"metrics":[]} {}`, 400},
		{`{"metrics":[]}` + strings.Repeat(" ", 80), 413},
	} {
		req := httptest.NewRequest(http.MethodPost, "/api/v1/ingest", strings.NewReader(tc.body))
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)
		if rec.Code != tc.status {
			t.Fatalf("ожидался %d, HTTP %d: %s", tc.status, rec.Code, rec.Body.String())
		}
	}
}

// Ошибка метки времени сохраняет позицию строки, а пустая метка передаётся как nil.
func TestCSVKeepsRecordIndicesAndRejectsBadTimestamps(t *testing.T) {
	got, invalid, err := parseCSV(strings.NewReader("source_id,metric,value,ts\ns,temp,0,not-a-time\ns,temp,22,\n"), 5000)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || len(invalid) != 1 || invalid[0] == "" || got[1].TS != nil || got[1].Value == nil || *got[1].Value != 22 {
		t.Fatalf("ошибка разбора: %+v %+v", got, invalid)
	}
}
