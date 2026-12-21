package benchmark_test

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/bonfirecraft/bth4go"
	"github.com/bonfirecraft/bth4go/redis"
	"github.com/bonfirecraft/bth4go/spi"
	goredis "github.com/redis/go-redis/v9"
)

func benchRedisAddr(b *testing.B) string {
	b.Helper()
	addr := os.Getenv("BTH_REDIS_ADDR")
	if addr == "" {
		b.Skip("BTH_REDIS_ADDR is not set; skipping Redis/Valkey benchmarks")
	}
	return addr
}

func newBenchRedisClient(b *testing.B, addr string) *goredis.Client {
	b.Helper()
	c := goredis.NewClient(&goredis.Options{
		Addr:     addr,
		PoolSize: 16,
	})
	b.Cleanup(func() { _ = c.Close() })
	return c
}

func cleanupBenchNamespace(ctx context.Context, c *goredis.Client, ns string) {
	pattern := "{" + ns + "}:*"
	var cursor uint64
	for {
		keys, next, err := c.Scan(ctx, cursor, pattern, 500).Result()
		if err != nil {
			return
		}
		if len(keys) > 0 {
			_ = c.Del(ctx, keys...).Err()
		}
		cursor = next
		if cursor == 0 {
			return
		}
	}
}

func BenchmarkRedisEnqueueAll100(b *testing.B) {
	addr := benchRedisAddr(b)
	ctx := b.Context()
	rc := newBenchRedisClient(b, addr)
	ns := fmt.Sprintf("bthbench-enq-%d", time.Now().UnixNano())
	b.Cleanup(func() { cleanupBenchNamespace(context.Background(), rc, ns) })

	store, err := redis.NewStore(rc, ns, redis.WithLogger(slog.New(slog.DiscardHandler)))
	if err != nil {
		b.Fatal(err)
	}
	if err := store.Init(ctx); err != nil {
		b.Fatal(err)
	}
	client, err := bth.NewClient(ctx, store, bth.WithClientLogger(slog.New(slog.DiscardHandler)))
	if err != nil {
		b.Fatal(err)
	}
	tt, err := bth.NewVoidTaskType("bench-redis-batch")
	if err != nil {
		b.Fatal(err)
	}
	reqs := make([]*bth.TaskRequest, 100)
	for i := range reqs {
		req, err := bth.NewVoidRequest(tt).Build()
		if err != nil {
			b.Fatal(err)
		}
		reqs[i] = req
	}

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if _, err := client.EnqueueAll(ctx, reqs); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(b.N*100)/b.Elapsed().Seconds(), "tasks/s")
}

func BenchmarkRedisThroughputVoid(b *testing.B) {
	runRedisThroughput(b, 10_000, false)
}

func BenchmarkRedisThroughputJSON(b *testing.B) {
	runRedisThroughput(b, 10_000, true)
}

func runRedisThroughput(b *testing.B, taskCount int, withJSON bool) {
	b.Helper()
	addr := benchRedisAddr(b)
	rc := newBenchRedisClient(b, addr)

	runStoreThroughput(b, taskCount, withJSON, func(ctx context.Context, iter int) (spi.FullStore, func(), error) {
		ns := fmt.Sprintf("bthbench-tp-%d-%d", time.Now().UnixNano(), iter)
		store, err := redis.NewStore(rc, ns, redis.WithLogger(slog.New(slog.DiscardHandler)))
		if err != nil {
			return nil, nil, err
		}
		if err := store.Init(ctx); err != nil {
			return nil, nil, err
		}
		cleanup := func() { cleanupBenchNamespace(context.Background(), rc, ns) }
		return store, cleanup, nil
	})
}
