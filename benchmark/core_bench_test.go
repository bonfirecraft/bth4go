package benchmark_test

import (
	"context"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bonfirecraft/bth4go"
	"github.com/bonfirecraft/bth4go/bthtest"
	"github.com/bonfirecraft/bth4go/spi"
)

type benchPayload struct {
	OrderID int64  `json:"order_id"`
	Email   string `json:"email"`
	Region  string `json:"region"`
}

func BenchmarkEnqueueVoid(b *testing.B) {
	ctx := b.Context()
	store := bthtest.NewInMemoryStore()
	if err := store.Init(ctx); err != nil {
		b.Fatal(err)
	}
	client, err := bth.NewClient(ctx, store, bth.WithClientLogger(slog.New(slog.DiscardHandler)))
	if err != nil {
		b.Fatal(err)
	}
	tt, err := bth.NewVoidTaskType("bench-void")
	if err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if _, err := bth.EnqueueVoid(ctx, client, tt); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkEnqueueJSON(b *testing.B) {
	ctx := b.Context()
	store := bthtest.NewInMemoryStore()
	if err := store.Init(ctx); err != nil {
		b.Fatal(err)
	}
	client, err := bth.NewClient(ctx, store, bth.WithClientLogger(slog.New(slog.DiscardHandler)))
	if err != nil {
		b.Fatal(err)
	}
	tt, err := bth.NewTaskType[benchPayload]("bench-json")
	if err != nil {
		b.Fatal(err)
	}
	payload := benchPayload{OrderID: 42, Email: "ops@example.com", Region: "ap-south-1"}

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if _, err := bth.Enqueue(ctx, client, tt, payload, bth.WithHeader("trace", "00-1234567890abcdef-01")); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkEnqueueAll100(b *testing.B) {
	ctx := b.Context()
	store := bthtest.NewInMemoryStore()
	if err := store.Init(ctx); err != nil {
		b.Fatal(err)
	}
	client, err := bth.NewClient(ctx, store, bth.WithClientLogger(slog.New(slog.DiscardHandler)))
	if err != nil {
		b.Fatal(err)
	}
	tt, err := bth.NewVoidTaskType("bench-batch")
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

type throughputObserver struct {
	target     int64
	enqueueEnd time.Time
	done       chan struct{}
	once       sync.Once
	applied    atomic.Int64
	mu         sync.Mutex
	latencies  []int64
}

func (o *throughputObserver) OnEvent(ev bth.TaskEvent) {
	switch e := ev.(type) {
	case bth.EventStarted:
		lat := time.Since(o.enqueueEnd).Nanoseconds()
		o.mu.Lock()
		o.latencies = append(o.latencies, lat)
		o.mu.Unlock()
	case bth.EventSucceeded:
		if e.Outcome == bth.OutcomeApplied && o.applied.Add(1) == o.target {
			o.once.Do(func() { close(o.done) })
		}
	}
}

func BenchmarkThroughputInMemoryVoid(b *testing.B) {
	runStoreThroughput(b, 10_000, false, func(ctx context.Context, _ int) (spi.FullStore, func(), error) {
		store := bthtest.NewInMemoryStore()
		if err := store.Init(ctx); err != nil {
			return nil, nil, err
		}
		return store, nil, nil
	})
}

func BenchmarkThroughputInMemoryJSON(b *testing.B) {
	runStoreThroughput(b, 10_000, true, func(ctx context.Context, _ int) (spi.FullStore, func(), error) {
		store := bthtest.NewInMemoryStore()
		if err := store.Init(ctx); err != nil {
			return nil, nil, err
		}
		return store, nil, nil
	})
}

func runStoreThroughput(
	b *testing.B,
	taskCount int,
	withJSON bool,
	newStore func(ctx context.Context, iter int) (spi.FullStore, func(), error),
) {
	b.Helper()
	ctx := b.Context()
	b.ReportAllocs()

	var totalEnqueueSec, totalExecSec float64
	var p50Ms, p99Ms float64

	b.ResetTimer()
	for iter := range b.N {
		b.StopTimer()
		store, cleanup, err := newStore(ctx, iter)
		if err != nil {
			b.Fatal(err)
		}
		client, err := bth.NewClient(ctx, store, bth.WithClientLogger(slog.New(slog.DiscardHandler)))
		if err != nil {
			if cleanup != nil {
				cleanup()
			}
			b.Fatal(err)
		}
		reqs := make([]*bth.TaskRequest, taskCount)
		reg := bth.NewProcessorRegistry()
		if withJSON {
			tt, err := bth.NewTaskType[benchPayload]("tp-json")
			if err != nil {
				if cleanup != nil {
					cleanup()
				}
				b.Fatal(err)
			}
			if err := bth.Register(reg, tt, func(context.Context, *bth.TaskContext, benchPayload) error {
				return nil
			}); err != nil {
				if cleanup != nil {
					cleanup()
				}
				b.Fatal(err)
			}
			payload := benchPayload{OrderID: 1001, Email: "user@example.com", Region: "ap-south-1"}
			for i := range reqs {
				req, err := bth.NewRequest(tt, payload).Header("trace", "00-abcdef1234567890-01").Build()
				if err != nil {
					if cleanup != nil {
						cleanup()
					}
					b.Fatal(err)
				}
				reqs[i] = req
			}
		} else {
			tt, err := bth.NewVoidTaskType("tp-void")
			if err != nil {
				if cleanup != nil {
					cleanup()
				}
				b.Fatal(err)
			}
			if err := bth.RegisterVoid(reg, tt, func(context.Context, *bth.TaskContext) error {
				return nil
			}); err != nil {
				if cleanup != nil {
					cleanup()
				}
				b.Fatal(err)
			}
			for i := range reqs {
				req, err := bth.NewVoidRequest(tt).Build()
				if err != nil {
					if cleanup != nil {
						cleanup()
					}
					b.Fatal(err)
				}
				reqs[i] = req
			}
		}

		b.StartTimer()
		enqStart := time.Now()
		if _, err := client.EnqueueAll(ctx, reqs); err != nil {
			if cleanup != nil {
				cleanup()
			}
			b.Fatal(err)
		}
		enqEnd := time.Now()
		totalEnqueueSec += enqEnd.Sub(enqStart).Seconds()

		obs := &throughputObserver{
			target:     int64(taskCount),
			enqueueEnd: enqEnd,
			done:       make(chan struct{}),
			latencies:  make([]int64, 0, taskCount),
		}
		runner, err := bth.NewRunner(ctx, store,
			bth.WithRegistry(reg),
			bth.WithConcurrency(bth.MustFixedConcurrency(64)),
			bth.WithClaimBatchSize(64),
			bth.WithIdlePollInterval(20*time.Millisecond),
			bth.WithSucceededRetention(0),
			bth.WithShutdownTimeout(10*time.Second),
			bth.WithObserver(obs),
			bth.WithLogger(slog.New(slog.DiscardHandler)),
		)
		if err != nil {
			if cleanup != nil {
				cleanup()
			}
			b.Fatal(err)
		}

		execStart := time.Now()
		if err := runner.Start(ctx); err != nil {
			if cleanup != nil {
				cleanup()
			}
			b.Fatal(err)
		}
		select {
		case <-obs.done:
		case <-time.After(60 * time.Second):
			runner.Stop(ctx)
			if cleanup != nil {
				cleanup()
			}
			b.Fatalf("timed out waiting for %d tasks (completed %d)", taskCount, obs.applied.Load())
		}
		totalExecSec += time.Since(execStart).Seconds()
		b.StopTimer()
		runner.Stop(ctx)
		if cleanup != nil {
			cleanup()
		}

		slices.Sort(obs.latencies)
		if n := len(obs.latencies); n > 0 {
			p50Ms = float64(obs.latencies[n*50/100]) / 1e6
			p99Ms = float64(obs.latencies[n*99/100]) / 1e6
		}
	}

	if totalEnqueueSec > 0 {
		b.ReportMetric(float64(b.N*taskCount)/totalEnqueueSec, "enqueue_tasks/s")
	}
	if totalExecSec > 0 {
		b.ReportMetric(float64(b.N*taskCount)/totalExecSec, "ack_tasks/s")
	}
	b.ReportMetric(p50Ms, "start_p50_ms")
	b.ReportMetric(p99Ms, "start_p99_ms")
}
