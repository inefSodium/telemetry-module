package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	"telemetry/internal/model"
)

type result struct {
	status, accepted, rejected int
	latency, launchLag         time.Duration
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	url := flag.String("url", "", "полный URL тестируемого метода")
	rate := flag.Int("http-rps", 0, "целевой темп HTTP-запросов в секунду")
	recordRate := flag.Int("rps", 20000, "целевой темп записей в секунду, если -http-rps не задан")
	batch := flag.Int("batch", 500, "число записей в каждом POST")
	workers := flag.Int("workers", 32, "число параллельных отправителей")
	duration := flag.Duration("d", 30*time.Second, "длительность подачи нагрузки")
	sources := flag.Int("sources", 20, "число источников")
	mode := flag.String("mode", "ingest", "сценарий: ingest или query")
	limit := flag.Duration("max-latency", 0, "порог максимального ответа; 0 отключает проверку")
	flag.Parse()
	if *batch < 1 || *batch > 5000 || *workers < 1 || *sources < 1 || *duration <= 0 ||
		*rate < 0 || (*rate == 0 && *recordRate <= 0) || *limit < 0 {
		return fmt.Errorf("недопустимые параметры нагрузки")
	}
	// Сценарий ingest отправляет измерения, а query читает готовые агрегаты.
	method := http.MethodPost
	path := "/api/v1/ingest"
	switch *mode {
	case "ingest":
	case "query":
		method = http.MethodGet
		path = "/api/v1/aggregates?limit=20"
		if *rate == 0 {
			return fmt.Errorf("для query укажите -http-rps")
		}
	default:
		return fmt.Errorf("неизвестный сценарий %q", *mode)
	}
	if *url == "" {
		*url = "http://localhost:8085" + path
	}
	// Без http-rps превращаем темп записей в темп запросов с учётом размера пакета.
	requestsPerSecond := float64(*rate)
	if *rate == 0 {
		requestsPerSecond = float64(*recordRate) / float64(*batch)
	}
	// Отправители используют общий HTTP-клиент, чтобы переиспользовать соединения.
	client := &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{
		MaxIdleConns: *workers, MaxIdleConnsPerHost: *workers, MaxConnsPerHost: *workers,
	}}
	defer client.CloseIdleConnections()

	// В jobs передаётся запланированное время отправки, по которому измеряется отставание.
	jobs := make(chan time.Time, max(*workers, min(100000, int(requestsPerSecond/4)+1)))
	results := make(chan result, *workers)
	var wg sync.WaitGroup
	rng := rand.New(rand.NewSource(42))
	for w := 0; w < *workers; w++ {
		// Готовим JSON один раз на воркер, чтобы сериализация не попадала в замер запроса.
		var body []byte
		if method == http.MethodPost {
			payload := model.Batch{Metrics: make([]model.Incoming, *batch)}
			for i := range payload.Metrics {
				value := rng.Float64() * 100
				payload.Metrics[i] = model.Incoming{SourceID: fmt.Sprintf("load-%03d", rng.Intn(*sources)), Metric: "cpu.usage", Value: &value}
			}
			var err error
			body, err = json.Marshal(payload)
			if err != nil {
				return err
			}
		}
		wg.Add(1)
		go func(body []byte) {
			defer wg.Done()
			for scheduledAt := range jobs {
				lag := time.Since(scheduledAt)
				res := send(client, method, *url, body)
				res.launchLag = lag
				results <- res
			}
		}(body)
	}

	start := time.Now()
	var scheduled, skipped int
	go func() {
		ticker := time.NewTicker(time.Millisecond)
		defer ticker.Stop()
		for tick := range ticker.C {
			elapsed := tick.Sub(start)
			if elapsed > *duration {
				elapsed = *duration
			}
			// Считаем общий план с начала прогона, чтобы задержки тиков не задавали темп нагрузки.
			due := int(elapsed.Seconds() * requestsPerSecond)
			for scheduled < due {
				select {
				case jobs <- start.Add(time.Duration(float64(time.Second) * float64(scheduled+1) / requestsPerSecond)):
				default:
					// Очередь заполнена, поэтому фиксируем пропуск генератора отдельно от ошибок API.
					skipped++
				}
				scheduled++
			}
			if elapsed >= *duration {
				break
			}
		}
		// После окончания подачи нагрузки ждём ответы на все уже поставленные задания.
		close(jobs)
		wg.Wait()
		close(results)
	}()
	var latencies []time.Duration
	var maxLaunchLag time.Duration
	status := make(map[int]int)
	accepted, rejected, failed := 0, 0, 0
	for sample := range results {
		latencies = append(latencies, sample.latency)
		maxLaunchLag = max(maxLaunchLag, sample.launchLag)
		status[sample.status]++
		accepted += sample.accepted
		rejected += sample.rejected
		if sample.status < 200 || sample.status >= 300 {
			failed++
		}
	}
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	at := func(p int) time.Duration {
		if len(latencies) == 0 {
			return 0
		}
		return latencies[(len(latencies)*p+99)/100-1]
	}
	var codes []int
	for code := range status {
		codes = append(codes, code)
	}
	sort.Ints(codes)
	labels := make([]string, 0, len(codes))
	for _, code := range codes {
		labels = append(labels, fmt.Sprintf("%d=%d", code, status[code]))
	}
	// Фактический темп учитывает время завершения последних запросов.
	elapsed := time.Since(start)
	fmt.Printf("http_target=%.2f duration=%s wall=%s scheduled=%d sent=%d http_per_sec=%.2f skipped=%d failed=%d statuses=[%s]\n", requestsPerSecond, *duration, elapsed.Round(time.Millisecond), scheduled, len(latencies), float64(len(latencies))/elapsed.Seconds(), skipped, failed, strings.Join(labels, " "))
	fmt.Printf("accepted=%d rejected=%d p50=%s p95=%s p99=%s max=%s launch_lag_max=%s\n", accepted, rejected, at(50), at(95), at(99), at(100), maxLaunchLag)
	// При включённом пороге учитываем максимальную задержку, ошибки, пропуски и полноту приёма POST.
	if *limit > 0 && (failed != 0 || skipped != 0 || at(100) > *limit || (method == http.MethodPost && accepted != len(latencies)**batch)) {
		return fmt.Errorf("нагрузочный критерий не выполнен")
	}
	return nil
}

// send измеряет задержку на клиенте до полного чтения ответа.
func send(client *http.Client, method, url string, body []byte) (out result) {
	start := time.Now()
	defer func() { out.latency = time.Since(start) }()
	req, err := http.NewRequest(method, url, bytes.NewReader(body))
	if err != nil {
		return
	}
	if method == http.MethodPost {
		req.Header.Set("Content-Type", "application/json")
	}
	rsp, err := client.Do(req)
	if err != nil {
		return
	}
	defer rsp.Body.Close()
	out.status = rsp.StatusCode
	if method == http.MethodPost {
		var reply struct{ Accepted, Rejected int }
		if err := json.NewDecoder(rsp.Body).Decode(&reply); err == nil {
			out.accepted, out.rejected = reply.Accepted, reply.Rejected
		} else {
			out.status = 0
		}
	}
	// Дочитываем тело до конца, чтобы замер включал получение ответа и соединение можно было переиспользовать.
	if _, err := io.Copy(io.Discard, rsp.Body); err != nil {
		out.status = 0
	}
	return
}
