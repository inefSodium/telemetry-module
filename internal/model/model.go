package model

import "time"

// Metric — одна телеметрическая запись после валидации и нормализации.
type Metric struct {
	TS       time.Time
	SourceID string
	Metric   string
	Value    float64
}

// Incoming — входной DTO. Указатели позволяют отличить
// отсутствующее поле от нулевого значения.
type Incoming struct {
	SourceID string   `json:"source_id"`
	Metric   string   `json:"metric"`
	Value    *float64 `json:"value"`
	TS       *int64   `json:"ts,omitempty"` // unix millis; отсутствие = время сервера
}

// Batch — пакет от агента.
type Batch struct {
	Metrics []Incoming `json:"metrics"`
}

// Aggregate — результат агрегации за окно.
type Aggregate struct {
	WindowSize string    `json:"window_size"`
	Bucket     time.Time `json:"bucket"`
	SourceID   string    `json:"source_id"`
	Metric     string    `json:"metric"`
	Count      int64     `json:"count"`
	Sum        float64   `json:"sum"`
	Min        float64   `json:"min"`
	Max        float64   `json:"max"`
	Avg        float64   `json:"avg"`
}

// ValidationError — причина отклонения записи.
type ValidationError struct {
	Index    int    `json:"index"`
	SourceID string `json:"source_id,omitempty"`
	Reason   string `json:"reason"`
}
