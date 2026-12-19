package api

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Сравниваем набор начал окон до и после округления обеих границ.
func TestBucketCeilingPreservesHalfOpenGrid(t *testing.T) {
	start := time.Date(2026, 12, 17, 15, 20, 0, 0, time.UTC)
	for _, offset := range []time.Duration{0, time.Nanosecond, time.Microsecond, 30 * time.Second, time.Minute} {
		from := start.Add(offset).Truncate(time.Microsecond)
		to := from.Add(3 * time.Minute)
		for step := -1; step < 5; step++ {
			bucket := start.Add(time.Duration(step) * time.Minute)
			want := !bucket.Before(from) && bucket.Before(to)
			got := !bucket.Before(bucketCeiling(start.Add(offset), time.Minute)) &&
				bucket.Before(bucketCeiling(to, time.Minute))
			if got != want {
				t.Fatalf("offset %v, bucket %v: got %v, want %v", offset, bucket, got, want)
			}
		}
	}
}

// Проверяем совместное чтение с одним ключом и отдельное чтение при смене ревизии или формата.
func TestAggregateCacheSharesReadsAndRefreshesAfterWrite(t *testing.T) {
	var cache aggregateCache
	var reads atomic.Int32
	fetch := func(context.Context) ([]byte, error) {
		reads.Add(1)
		return []byte("response"), nil
	}
	var wg sync.WaitGroup
	ctx := context.Background()
	key := aggregateCacheKey{format: "json", revision: 1}
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			got, err := cache.load(ctx, key, fetch)
			if err != nil || string(got) != "response" {
				t.Errorf("got %q, err=%v", got, err)
			}
		}()
	}
	wg.Wait()
	if reads.Load() != 1 {
		t.Fatalf("database reads: %d", reads.Load())
	}
	for _, next := range []aggregateCacheKey{{format: "json", revision: 2}, {format: "csv", revision: 2}} {
		if _, err := cache.load(ctx, next, fetch); err != nil {
			t.Fatal(err)
		}
	}
	if reads.Load() != 3 {
		t.Fatalf("database reads after revision or format change: %d", reads.Load())
	}
}
