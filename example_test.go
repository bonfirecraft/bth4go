package bth_test

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bonfirecraft/bth4go"
	"github.com/bonfirecraft/bth4go/bthtest"
	"github.com/bonfirecraft/bth4go/spi"
)

func TestErgonomicEnqueueOptionsAndZoneName(t *testing.T) {
	ctx := t.Context()
	store := bthtest.NewInMemoryStore()
	if err := store.Init(ctx); err != nil {
		t.Fatalf("Init: %v", err)
	}

	type emailPayload struct {
		To      string `json:"to"`
		Subject string `json:"subject"`
	}
	sendEmail := bth.MustTaskType[emailPayload]("send-email")
	cleanup := bth.MustVoidTaskType("cleanup")

	var emails, cleanups atomic.Int32
	reg := bth.NewProcessorRegistry()
	bth.MustRegister(reg, sendEmail, func(ctx context.Context, tc *bth.TaskContext, p emailPayload) error {
		if p.To != "ops@example.com" || tc.Headers()["trace"] != "t-1" {
			t.Errorf("unexpected payload=%+v headers=%v", p, tc.Headers())
		}
		emails.Add(1)
		return nil
	})
	bth.MustRegisterVoid(reg, cleanup, func(ctx context.Context, tc *bth.TaskContext) error {
		cleanups.Add(1)
		return nil
	})

	runner, err := bth.NewRunner(ctx, store,
		bth.WithRegistry(reg),
		bth.WithConcurrency(bth.MustFixedConcurrency(2)),
		bth.WithIdlePollInterval(10*time.Millisecond),
		bth.WithShutdownTimeout(2*time.Second),
	)
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}
	if err := runner.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer runner.Stop(context.Background())

	res, err := bth.Enqueue(ctx, runner.Client(), sendEmail, emailPayload{
		To:      "ops@example.com",
		Subject: "Hello from bth4go",
	},
		bth.WithUniqueKeyKeep("email-1", time.Minute),
		bth.WithHeader("trace", "t-1"),
		bth.WithMaxAttempts(3),
	)
	if err != nil || res.Duplicate || !res.Created {
		t.Fatalf("Enqueue = (%+v, %v)", res, err)
	}

	dup, err := bth.Enqueue(ctx, runner.Client(), sendEmail, emailPayload{To: "ops@example.com"},
		bth.WithUniqueKey("email-1"),
	)
	if err != nil || !dup.Duplicate || dup.ID != res.ID {
		t.Fatalf("dup Enqueue = (%+v, %v)", dup, err)
	}

	if _, err := bth.EnqueueVoid(ctx, runner.Client(), cleanup); err != nil {
		t.Fatalf("EnqueueVoid: %v", err)
	}

	deadline := time.Now().Add(3 * time.Second)
	for (emails.Load() < 1 || cleanups.Load() < 1) && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if emails.Load() != 1 || cleanups.Load() != 1 {
		t.Fatalf("emails=%d cleanups=%d, want 1, 1", emails.Load(), cleanups.Load())
	}

	// Verify portable zone validation on schedules.
	sched, err := bth.NewVoidCronSchedule("nightly", cleanup, "0 3 * * *", bth.OverlapSkip)
	if err != nil {
		t.Fatalf("NewVoidCronSchedule: %v", err)
	}
	zoned, err := sched.WithZoneName("+05:30")
	if err != nil {
		t.Fatalf("WithZoneName(+05:30): %v", err)
	}
	if _, err := runner.Client().PutSchedule(ctx, zoned); err != nil {
		t.Fatalf("PutSchedule(+05:30): %v", err)
	}
	if _, err := runner.Client().PutSchedule(ctx, sched.WithZone(time.Local)); !errors.Is(err, bth.ErrValidation) {
		t.Fatalf("PutSchedule(time.Local) err = %v, want ErrValidation", err)
	}
}

type ctxCheckingStore struct {
	*bthtest.InMemoryStore
}

func (s *ctxCheckingStore) Ack(ctx context.Context, id int64, revision int, keep, keepPayload bool, effect *spi.ScheduleEffect) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	return s.InMemoryStore.Ack(ctx, id, revision, keep, keepPayload, effect)
}

func (s *ctxCheckingStore) AckAll(ctx context.Context, leases []spi.LeaseRef, keep, keepPayload bool) ([]bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return s.InMemoryStore.AckAll(ctx, leases, keep, keepPayload)
}

func TestShutdownOutcomeWriteSucceedsAfterTimeout(t *testing.T) {
	ctx := t.Context()
	store := &ctxCheckingStore{InMemoryStore: bthtest.NewInMemoryStore()}
	if err := store.Init(ctx); err != nil {
		t.Fatalf("Init: %v", err)
	}

	tt := bth.MustVoidTaskType("slow-finish")
	started := make(chan struct{})
	release := make(chan struct{})
	reg := bth.NewProcessorRegistry()
	bth.MustRegisterVoid(reg, tt, func(ctx context.Context, tc *bth.TaskContext) error {
		close(started)
		<-release
		return nil
	})

	runner, err := bth.NewRunner(ctx, store,
		bth.WithRegistry(reg),
		bth.WithConcurrency(bth.MustFixedConcurrency(1)),
		bth.WithIdlePollInterval(10*time.Millisecond),
		bth.WithLeaseDuration(5*time.Second),
		bth.WithShutdownTimeout(50*time.Millisecond),
		bth.WithLogger(slog.New(slog.DiscardHandler)),
	)
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}
	if err := runner.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	res, err := bth.EnqueueVoid(ctx, runner.Client(), tt)
	if err != nil {
		t.Fatalf("EnqueueVoid: %v", err)
	}

	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("task did not start in time")
	}

	// Stop times out while the task is still running, cancelling leaseCtx.
	if runner.Stop(ctx) {
		t.Fatal("expected Stop to return false while task is still running")
	}

	// Finish the task shortly after shutdownTimeout; its Ack must still commit on a decoupled outcomeCtx.
	close(release)

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		tv, err := runner.Admin().Task(ctx, res.ID)
		if err != nil {
			t.Fatalf("Task: %v", err)
		}
		if tv != nil && tv.State() == bth.StateSucceeded {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	tv, _ := runner.Admin().Task(ctx, res.ID)
	t.Fatalf("task did not reach SUCCEEDED after post-timeout completion (state=%v)", tv.State())
}
