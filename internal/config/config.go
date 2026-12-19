package config

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"golang.org/x/crypto/bcrypt"
)

// объединяет настройки HTTP, PostgreSQL, очереди, окон и входа администратора
type Config struct {
	Server struct {
		Addr         string
		ReadTimeout  time.Duration //время на чтение HTTP запроса
		WriteTimeout time.Duration // время на  запись ответа сервером
		MaxBodyBytes int64
	}
	Database struct {
		DSN      string
		MaxConns int //максимальное количество подключений к БД
	}
	Ingest struct {
		BufferSize     int
		FlushInterval  time.Duration //Сброс данных в БД
		FlushBatch     int
		MaxBatchItems  int //Кол-во измерений в однои пакете
		MaxSkewFuture  time.Duration
		MaxSkewPast    time.Duration
		AllowedSources []string //доппериод ожидани для точной записи
		BlockedSources []string
	}
	Aggregation struct {
		Windows          []time.Duration
		LateArrivalGrace time.Duration
		MaxOpenWindows   int
	}
	Auth struct {
		AdminUser      string
		legacyPassword string
		PasswordHash   string
		JWTSecret      string
		TokenTTL       time.Duration
	}
}

const demoPasswordHash = "$2a$10$MBRZaXfd1E0VOhAI2MisEua/H9NQZ91yBECgUTfDuURLI3BXYjFXC"

// Default задаёт исходные значения для локального запуска и модульных тестов.
func Default() *Config {
	c := &Config{}
	c.Server.Addr = "127.0.0.1:8080"
	c.Server.ReadTimeout = 10 * time.Second
	c.Server.WriteTimeout = 15 * time.Second
	c.Server.MaxBodyBytes = 4 << 20
	c.Database.DSN = "postgres://telemetry:telemetry@localhost:5432/telemetry?sslmode=disable"
	c.Database.MaxConns = 8
	c.Ingest.BufferSize = 100_000
	c.Ingest.FlushInterval = time.Second
	c.Ingest.FlushBatch = 5000
	c.Ingest.MaxBatchItems = 5000
	c.Ingest.MaxSkewFuture = time.Minute
	c.Ingest.MaxSkewPast = 24 * time.Hour
	c.Aggregation.Windows = []time.Duration{time.Minute, 5 * time.Minute, time.Hour}
	c.Aggregation.LateArrivalGrace = 2 * time.Minute
	c.Aggregation.MaxOpenWindows = 20_000
	c.Auth.AdminUser = "admin"
	c.Auth.PasswordHash = demoPasswordHash
	c.Auth.TokenTTL = 12 * time.Hour
	return c
}

// накладывает настройки на значения по умолчанию, затем применяет переменные окружения.
func Load(path string) (*Config, error) {
	c := Default()
	if path != "" {
		raw, err := os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("чтение конфигурации: %w", err)
		}
		if err := parseYAML(string(raw), c); err != nil {
			return nil, err
		}
	}
	// Compose переопределяет адрес сервера и параметры подключения через окружение контейнера.
	if v := os.Getenv("DATABASE_DSN"); v != "" {
		c.Database.DSN = v
	}
	if v := os.Getenv("AUTH_ADMIN_PASSWORD"); v != "" {
		c.Auth.legacyPassword = v
	}
	if v := os.Getenv("AUTH_PASSWORD_HASH"); v != "" {
		c.Auth.PasswordHash = v
	}
	if v := os.Getenv("AUTH_JWT_SECRET"); v != "" {
		c.Auth.JWTSecret = v
	}
	if v := os.Getenv("SERVER_ADDR"); v != "" {
		c.Server.Addr = v
	}
	if c.Auth.legacyPassword != "" && c.Auth.PasswordHash == demoPasswordHash && os.Getenv("AUTH_PASSWORD_HASH") == "" {
		hash, err := bcrypt.GenerateFromPassword([]byte(c.Auth.legacyPassword), bcrypt.DefaultCost)
		if err != nil {
			return nil, fmt.Errorf("хеширование пароля: %w", err)
		}
		c.Auth.PasswordHash = string(hash)
	}
	c.Auth.legacyPassword = ""
	if _, err := bcrypt.Cost([]byte(c.Auth.PasswordHash)); err != nil {
		return nil, fmt.Errorf("auth.password_hash: ожидается bcrypt-хеш: %w", err)
	}
	// При случайном ключе выданные токены перестают проходить проверку после перезапуска.
	if c.Auth.JWTSecret == "" || c.Auth.JWTSecret == "dev-secret-change-me" {
		var key [32]byte
		if _, err := rand.Read(key[:]); err != nil {
			return nil, fmt.Errorf("генерация ключа JWT: %w", err)
		}
		c.Auth.JWTSecret = hex.EncodeToString(key[:])
	}

	// Проверяем пределы буфера, порции сброса и входного пакета до запуска сервера.
	if c.Ingest.BufferSize < 1 || c.Ingest.BufferSize > 100_000 || c.Ingest.FlushBatch < 1 ||
		c.Ingest.FlushBatch > 100_000 || c.Ingest.MaxBatchItems < 1 || c.Ingest.MaxBatchItems > 5000 ||
		c.Ingest.FlushInterval <= 0 || c.Ingest.MaxSkewPast < 0 || c.Ingest.MaxSkewFuture < 0 {
		return nil, fmt.Errorf("ingest: недопустимые параметры буфера, пакета или времени")
	}
	if c.Server.MaxBodyBytes <= 0 || c.Server.ReadTimeout <= 0 || c.Server.WriteTimeout <= 0 ||
		c.Database.MaxConns < 1 || c.Aggregation.MaxOpenWindows < 1 || c.Aggregation.LateArrivalGrace < 0 ||
		c.Auth.TokenTTL <= 0 || c.Auth.AdminUser == "" {
		return nil, fmt.Errorf("недопустимые параметры сервера, СУБД, агрегации или аутентификации")
	}
	if len(c.Aggregation.Windows) == 0 || len(c.Aggregation.Windows) > 8 {
		return nil, fmt.Errorf("aggregation.windows: ожидается от 1 до 8 интервалов")
	}
	for _, d := range c.Aggregation.Windows {
		if d < time.Second || d > 24*time.Hour {
			return nil, fmt.Errorf("aggregation.windows: интервал вне диапазона 1s..24h: %s", d)
		}
	}

	return c, nil
}

// поддерживает секции с парами «ключ: значение» из config.yaml.
func parseYAML(src string, c *Config) error {
	section := ""
	for n, line := range strings.Split(src, "\n") {
		line = stripComment(line)
		if strings.TrimSpace(line) == "" {
			continue
		}
		indent := len(line) - len(strings.TrimLeft(line, " "))
		t := strings.TrimSpace(line)

		if indent == 0 && strings.HasSuffix(t, ":") {
			section = strings.TrimSuffix(t, ":")
			continue
		}
		key, val, ok := strings.Cut(t, ":")
		if !ok {
			return fmt.Errorf("config.yaml:%d: ожидалось 'ключ: значение'", n+1)
		}
		key, val = strings.TrimSpace(key), strings.TrimSpace(val)
		if err := assign(c, section, key, val); err != nil {
			return fmt.Errorf("config.yaml:%d: %w", n+1, err)
		}
	}
	return nil
}

func stripComment(s string) string {
	if i := strings.Index(s, "#"); i >= 0 {
		return s[:i]
	}
	return s
}

// assign переводит текстовое значение в тип соответствующего поля конфигурации.
func assign(c *Config, section, key, val string) error {
	unq := strings.Trim(val, `"'`)
	dur := func() (time.Duration, error) { return time.ParseDuration(unq) }
	num := func() (int, error) { return strconv.Atoi(unq) }
	list := func() []string {
		unq = strings.Trim(unq, "[]")
		if strings.TrimSpace(unq) == "" {
			return nil
		}
		parts := strings.Split(unq, ",")
		out := make([]string, 0, len(parts))
		for _, p := range parts {
			if p = strings.Trim(strings.TrimSpace(p), `"'`); p != "" {
				out = append(out, p)
			}
		}
		return out
	}
	setDur := func(dst *time.Duration) error {
		d, err := dur()
		if err != nil {
			return err
		}
		*dst = d
		return nil
	}
	setInt := func(dst *int) error {
		v, err := num()
		if err != nil {
			return err
		}
		*dst = v
		return nil
	}

	switch section + "." + key {
	case "server.addr":
		c.Server.Addr = unq
	case "server.read_timeout":
		return setDur(&c.Server.ReadTimeout)
	case "server.write_timeout":
		return setDur(&c.Server.WriteTimeout)
	case "server.max_body_bytes":
		v, err := num()
		c.Server.MaxBodyBytes = int64(v)
		return err
	case "database.dsn":
		c.Database.DSN = unq
	case "database.max_conns":
		return setInt(&c.Database.MaxConns)
	case "ingest.buffer_size":
		return setInt(&c.Ingest.BufferSize)
	case "ingest.flush_interval":
		return setDur(&c.Ingest.FlushInterval)
	case "ingest.flush_batch":
		return setInt(&c.Ingest.FlushBatch)
	case "ingest.max_batch_items":
		return setInt(&c.Ingest.MaxBatchItems)
	case "ingest.max_skew_future":
		return setDur(&c.Ingest.MaxSkewFuture)
	case "ingest.max_skew_past":
		return setDur(&c.Ingest.MaxSkewPast)
	case "ingest.allowed_sources":
		c.Ingest.AllowedSources = list()
	case "ingest.blocked_sources":
		c.Ingest.BlockedSources = list()
	case "aggregation.windows":
		c.Aggregation.Windows = nil
		for _, s := range list() {
			d, err := time.ParseDuration(s)
			if err != nil {
				return fmt.Errorf("окно %q: %w", s, err)
			}
			if d <= 0 {
				return fmt.Errorf("окно %q: должно быть положительным", s)
			}
			c.Aggregation.Windows = append(c.Aggregation.Windows, d)
		}
	case "aggregation.late_arrival_grace":
		return setDur(&c.Aggregation.LateArrivalGrace)
	case "aggregation.max_open_windows":
		return setInt(&c.Aggregation.MaxOpenWindows)
	case "auth.admin_user":
		c.Auth.AdminUser = unq
	case "auth.admin_password":
		c.Auth.legacyPassword = unq
	case "auth.password_hash":
		c.Auth.PasswordHash = unq
	case "auth.jwt_secret":
		c.Auth.JWTSecret = unq
	case "auth.token_ttl":
		return setDur(&c.Auth.TokenTTL)
	default:
		return fmt.Errorf("неизвестный параметр %s.%s", section, key)
	}
	return nil
}
