package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"telemetry/internal/agg"
	"telemetry/internal/api"
	"telemetry/internal/config"
	"telemetry/internal/store"
)

func main() {
	cfgPath := flag.String("config", "config.yaml", "путь к YAML-конфигурации")
	flag.Parse()

	if err := run(*cfgPath); err != nil {
		log.Fatal(err)
	}
}

func run(configPath string) error {
	cfg, err := config.Load(configPath)
	if err != nil {
		return err
	}
	ctx, stopSignals := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stopSignals()

	// Общий Store используется воркером для записи и HTTP-обработчиками для чтения.
	st, err := store.Connect(ctx, cfg.Database.DSN, cfg.Database.MaxConns)
	if err != nil {
		return err
	}
	defer st.Close()

	eng := agg.New(cfg, st)
	// Воркер продолжает принимать записи от активных HTTP-обработчиков до остановки сервера.
	workerCtx, stopWorker := context.WithCancel(context.Background())
	defer stopWorker()
	done := make(chan error, 1)
	// Фоновая горутина читает очередь независимо от обработки HTTP-запросов.
	go func() { done <- eng.Run(workerCtx) }()

	srv := &http.Server{
		Addr:              cfg.Server.Addr,
		Handler:           api.NewServer(cfg, st, eng).Handler(),
		ReadHeaderTimeout: cfg.Server.ReadTimeout,
		ReadTimeout:       cfg.Server.ReadTimeout,
		WriteTimeout:      cfg.Server.WriteTimeout,
		IdleTimeout:       45 * time.Second,
	}
	serve := make(chan error, 1)
	go func() {
		log.Printf("модуль запущен на %s", cfg.Server.Addr)
		serve <- srv.ListenAndServe()
	}()

	// Основной поток ждёт сигнала остановки или завершения сервера либо воркера.
	var runErr error
	select {
	case <-ctx.Done():
	case runErr = <-serve:
		if errors.Is(runErr, http.ErrServerClosed) {
			runErr = nil
		}
	case runErr = <-done:
		_ = srv.Close()
		return runErr
	}

	// Сначала завершаем приём HTTP-запросов, затем передаём воркеру сигнал дочитать очередь.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.Server.ReadTimeout+cfg.Server.WriteTimeout)
	err = srv.Shutdown(shutdownCtx)
	cancel()
	if err != nil {
		_ = srv.Close()
	}
	log.Println("остановка: сбрасываем буфер в СУБД")
	// После завершения HTTP-обработчиков воркер дочитывает очередь и сбрасывает остаток в СУБД.
	stopWorker()
	return errors.Join(runErr, err, <-done)
}
