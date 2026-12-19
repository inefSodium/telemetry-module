package api

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"strings"
	"time"

	"telemetry/internal/agg"
	"telemetry/internal/config"
	"telemetry/internal/store"

	"golang.org/x/crypto/bcrypt"
)

// Server связывает маршруты HTTP с движком, хранилищем и метриками ответов.
type Server struct {
	cfg        *config.Config
	st         *store.Store
	eng        *agg.Engine
	routes     map[string][]route //таблица маршрутов
	latency    *LatencyMetrics    //статистика времени обработки запросов
	aggregates aggregateCache
}

func NewServer(cfg *config.Config, st *store.Store, eng *agg.Engine) *Server {
	s := &Server{
		cfg:     cfg,
		st:      st,
		eng:     eng,
		routes:  make(map[string][]route),
		latency: NewLatencyMetrics(10000),
	}
	s.registerRoutes()
	return s
}

func (s *Server) Handler() http.Handler {
	return latencyMiddleware(s.latency)(http.HandlerFunc(s.serveRoute))
}

// Методы управления проходят через requireAdmin, а вход, приём и чтение зарегистрированы отдельно.
func (s *Server) registerRoutes() {
	s.handle("/api/v1/ingest", http.MethodPost, s.handleIngest)
	s.handle("/api/v1/aggregates", http.MethodGet, s.handleAggregates)
	s.handle("/api/v1/health", http.MethodGet, s.handleHealth)

	s.handle("/api/v1/admin/login", http.MethodPost, s.handleLogin)
	s.handle("/api/v1/admin/stats", http.MethodGet, s.requireAdmin(s.handleStats))
	s.handle("/api/v1/admin/metrics", http.MethodGet, s.requireAdmin(s.handleMetrics))
	s.handle("/api/v1/admin/errors", http.MethodGet, s.requireAdmin(s.handleErrors))
	s.handle("/api/v1/admin/sources", http.MethodGet, s.requireAdmin(s.handleSources))
	s.handle("/api/v1/admin/acl", http.MethodGet, s.requireAdmin(s.handleGetACL))
	s.handle("/api/v1/admin/acl", http.MethodPut, s.requireAdmin(s.handlePutACL))
	s.handle("/api/v1/admin/windows", http.MethodPut, s.requireAdmin(s.handlePutWindows))
	s.handle("/api/v1/admin/upload", http.MethodPost, s.requireAdmin(s.handleUpload))

	s.handle("/openapi.yaml", http.MethodGet, s.handleOpenAPI)
	s.handle("/docs", http.MethodGet, s.handleDocs)
	s.handle("/", http.MethodGet, s.handleUI)
}

type route struct {
	method  string
	handler http.HandlerFunc
}

// добавление маршрута в таблицу
func (s *Server) handle(path, method string, handler http.HandlerFunc) {
	s.routes[path] = append(s.routes[path], route{method, handler})
}

// Маршрут выбирается по пути и методу, а HEAD допускается для обработчиков GET.
func (s *Server) serveRoute(w http.ResponseWriter, r *http.Request) {
	routes := s.routes[r.URL.Path]
	if len(routes) == 0 {
		http.NotFound(w, r)
		return
	}
	for _, item := range routes {
		if r.Method == item.method || (r.Method == http.MethodHead && item.method == http.MethodGet) {
			item.handler(w, r)
			return
		}
	}
	var allowed []string
	for _, item := range routes {
		allowed = append(allowed, item.method)
		if item.method == http.MethodGet {
			allowed = append(allowed, http.MethodHead)
		}
	}
	// Для существующего пути с неверным методом сообщаем допустимые методы в заголовке Allow.
	w.Header().Set("Allow", strings.Join(allowed, ", "))
	writeErr(w, http.StatusMethodNotAllowed, "метод не поддерживается")
}

// отправляет HTTP ответ в формате JSON
func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		log.Printf("сериализация ответа: %v", err)
	}
}

// функция отправки ошибок
func writeErr(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}

// Выпуск и проверка JWT

var errBadToken = errors.New("недействительный токен")

func b64(b []byte) string { return base64.RawURLEncoding.EncodeToString(b) }

// Содание токена
func (s *Server) issueToken(sub string) (string, error) {
	header := b64([]byte(`{"alg":"HS256","typ":"JWT"}`))
	payload, err := json.Marshal(map[string]any{
		"sub": sub,
		"exp": time.Now().Add(s.cfg.Auth.TokenTTL).Unix(),
		"iat": time.Now().Unix(),
	})
	if err != nil {
		return "", err
	}
	signing := header + "." + b64(payload)
	mac := hmac.New(sha256.New, []byte(s.cfg.Auth.JWTSecret))
	mac.Write([]byte(signing))
	return signing + "." + b64(mac.Sum(nil)), nil
}

// Проверка токена
func (s *Server) verifyToken(tok string) error {
	parts := strings.Split(tok, ".")
	if len(parts) != 3 {
		return errBadToken
	}
	mac := hmac.New(sha256.New, []byte(s.cfg.Auth.JWTSecret))
	mac.Write([]byte(parts[0] + "." + parts[1]))
	sig, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil || !hmac.Equal(sig, mac.Sum(nil)) {
		return errBadToken
	}
	raw, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return errBadToken
	}
	// После проверки подписи сверяем срок действия и имя администратора.
	var claims struct {
		Sub string `json:"sub"`
		Exp int64  `json:"exp"`
	}
	if err := json.Unmarshal(raw, &claims); err != nil {
		return errBadToken
	}
	if time.Now().Unix() >= claims.Exp || claims.Sub != s.cfg.Auth.AdminUser {
		return errBadToken
	}
	return nil
}

// передаёт запрос обработчику после проверки Bearer-токена.
func (s *Server) requireAdmin(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		const prefix = "Bearer "
		h := r.Header.Get("Authorization")
		if !strings.HasPrefix(h, prefix) {
			w.Header().Set("WWW-Authenticate", "Bearer")
			writeErr(w, http.StatusUnauthorized, "требуется токен администратора")
			return
		}
		if err := s.verifyToken(strings.TrimSpace(h[len(prefix):])); err != nil {
			writeErr(w, http.StatusUnauthorized, err.Error())
			return
		}
		next(w, r)
	}
}

// проверяет пароль по bcrypt-хешу и выдаёт токен со сроком действия.
func (s *Server) handleLogin(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Username string `json:"username"`
		Password string `json:"password"`
	}
	if err := readJSON(http.MaxBytesReader(w, r.Body, 4096), &in); err != nil {
		writeErr(w, http.StatusBadRequest, "некорректный JSON")
		return
	}

	userOK := subtle.ConstantTimeCompare([]byte(in.Username), []byte(s.cfg.Auth.AdminUser)) == 1
	if !userOK {
		writeErr(w, http.StatusUnauthorized, "неверные учётные данные")
		return
	}

	if bcrypt.CompareHashAndPassword([]byte(s.cfg.Auth.PasswordHash), []byte(in.Password)) != nil {
		writeErr(w, http.StatusUnauthorized, "неверные учётные данные")
		return
	}

	tok, err := s.issueToken(in.Username)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "не удалось выпустить токен")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"token": tok, "expires_in": int(s.cfg.Auth.TokenTTL.Seconds())})
}

// проверяет доступность СУБД с отдельным коротким тайм-аутом.
func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 150*time.Millisecond)
	defer cancel()
	dbOK := s.st != nil && s.st.Ping(ctx) == nil
	code := http.StatusOK
	if !dbOK {
		code = http.StatusServiceUnavailable
	}
	writeJSON(w, code, map[string]any{
		"status":   map[bool]string{true: "ok", false: "degraded"}[dbOK],
		"database": dbOK,
	})
}

// отдаёт измеренные задержки и целевые границы из ТЗ.
func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	metrics := s.latency.Snapshot()
	metrics["rps_target"] = 5000
	metrics["latency_limit"] = 200
	writeJSON(w, http.StatusOK, metrics)
}
