package model

import "time"

// Metric хранит проверенное измерение, готовое для передачи через канал движка.
type Metric struct {
	// Время приведено к UTC и используется для определения начала окна.
	TS       time.Time
	SourceID string
	Metric   string
	Value    float64
}

// Incoming хранит измерение агента до проверки, а указатели отличают пропущенное число от нуля.
type Incoming struct {
	SourceID string   `json:"source_id"`
	Metric   string   `json:"metric"`
	Value    *float64 `json:"value"`
	TS       *int64   `json:"ts,omitempty"` // Unix-время в миллисекундах. Пустое поле заменяется временем сервера.
}

// Batch объединяет измерения, полученные в одном JSON-запросе.
type Batch struct {
	Metrics []Incoming `json:"metrics"`
}

// Aggregate хранит одну строку статистики по длительности, началу окна, источнику и метрике.
type Aggregate struct {
	WindowSize string    `json:"window_size"`
	Bucket     time.Time `json:"bucket"`
	SourceID   string    `json:"source_id"`
	Metric     string    `json:"metric"`
	// Count относится к числу исходных измерений внутри этой строки агрегата.
	Count int64   `json:"count"`
	Sum   float64 `json:"sum"`
	Min   float64 `json:"min"`
	Max   float64 `json:"max"`
	// Среднее вычисляется по сумме и количеству всех измерений окна.
	Avg float64 `json:"avg"`
}

// ValidationError описывает отказ по отдельной записи с индексом в исходном пакете.
type ValidationError struct {
	// Нумерация записей в пакете начинается с нуля.
	Index    int    `json:"index"`
	SourceID string `json:"source_id,omitempty"`
	Reason   string `json:"reason"`
}
