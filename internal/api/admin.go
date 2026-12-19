package api

import (
	"net/http"
	"runtime"
	"time"
)

// handleStats объединяет показатели движка, памяти Go и задержек HTTP.
func (s *Server) handleStats(w http.ResponseWriter, r *http.Request) {
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	snap := s.eng.Snapshot()
	snap["heap_mb"] = float64(ms.HeapAlloc) / (1 << 20)
	snap["sys_mb"] = float64(ms.Sys) / (1 << 20)
	snap["goroutines"] = runtime.NumGoroutine()
	snap["uptime_windows"] = len(s.eng.Windows())

	for key, value := range s.latency.Snapshot() {
		snap[key] = value
	}

	writeJSON(w, http.StatusOK, snap)
}

// handleErrors возвращает сохранённый журнал и отдельный снимок последних ошибок в памяти.
func (s *Server) handleErrors(w http.ResponseWriter, r *http.Request) {
	dbRows, err := s.st.RecentErrors(r.Context(), 100)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "журнал ошибок недоступен")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"persisted": dbRows, "in_memory": s.eng.RecentErrors()})
}

// handleSources читает идентификаторы источников, по которым уже сохранены агрегаты.
func (s *Server) handleSources(w http.ResponseWriter, r *http.Request) {
	ids, err := s.st.Sources(r.Context())
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "не удалось получить список источников")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"sources": ids})
}

func (s *Server) handleGetACL(w http.ResponseWriter, r *http.Request) {
	allowed, blocked := s.eng.ACL()
	writeJSON(w, http.StatusOK, map[string]any{"allowed": allowed, "blocked": blocked})
}

// handlePutACL проверяет идентификаторы перед полной заменой обоих списков источников.
func (s *Server) handlePutACL(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Allowed []string `json:"allowed"`
		Blocked []string `json:"blocked"`
	}
	if err := readJSON(http.MaxBytesReader(w, r.Body, 1<<16), &in); err != nil {
		writeErr(w, http.StatusBadRequest, "некорректный JSON")
		return
	}
	for _, id := range append(append([]string{}, in.Allowed...), in.Blocked...) {
		if !idRe.MatchString(id) {
			writeErr(w, http.StatusBadRequest, "недопустимый идентификатор источника: "+id)
			return
		}
	}
	s.eng.SetACL(in.Allowed, in.Blocked)
	writeJSON(w, http.StatusOK, map[string]any{"allowed": in.Allowed, "blocked": in.Blocked})
}

// handlePutWindows разбирает интервалы и применяет их к дальнейшей обработке измерений в воркере.
func (s *Server) handlePutWindows(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Windows []string `json:"windows"`
	}
	if err := readJSON(http.MaxBytesReader(w, r.Body, 1<<16), &in); err != nil {
		writeErr(w, http.StatusBadRequest, "некорректный JSON")
		return
	}
	if len(in.Windows) == 0 || len(in.Windows) > 8 {
		writeErr(w, http.StatusBadRequest, "windows: от 1 до 8 интервалов")
		return
	}
	ds := make([]time.Duration, 0, len(in.Windows))
	for _, v := range in.Windows {
		d, err := time.ParseDuration(v)
		if err != nil || d < time.Second || d > 24*time.Hour {
			writeErr(w, http.StatusBadRequest, "недопустимый интервал: "+v+" (1s..24h)")
			return
		}
		ds = append(ds, d)
	}
	s.eng.SetWindows(ds)
	writeJSON(w, http.StatusOK, map[string]any{"windows": s.eng.Windows()})
}
