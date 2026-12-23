package bth

import (
	"context"
	"errors"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"
)

func TestSlotGateEarlyFreeAndInFlightBound(t *testing.T) {
	t.Parallel()

	gate := newSlotGate(2)
	ctx := context.Background()

	got := gate.reserve(ctx, 5, 10*time.Millisecond)
	if got != 2 {
		t.Fatalf("reserve=%d, want 2", got)
	}
	if gate.availableSlots() != 0 || gate.availableInFlight() != 2 {
		t.Fatalf("after reserve(2): slots=%d inFlight=%d", gate.availableSlots(), gate.availableInFlight())
	}

	// Simulate two tasks freeing their execution slots while still writing outcomes (holding in-flight permits).
	releaseWrite := make(chan struct{})
	freed := make(chan struct{}, 2)
	var wg sync.WaitGroup
	for range 2 {
		wg.Go(func() {
			gate.run(func(freeSlot func()) {
				freeSlot()
				freeSlot() // idempotent
				freed <- struct{}{}
				<-releaseWrite
			})
		})
	}
	<-freed
	<-freed

	// Two slots are free again, and 2 in-flight permits remain (2x limit = 4 total).
	got2 := gate.reserve(ctx, 5, 10*time.Millisecond)
	if got2 != 2 {
		t.Fatalf("second reserve=%d, want 2", got2)
	}
	if gate.availableInFlight() != 0 {
		t.Fatalf("expected 0 in-flight permits remaining, got %d", gate.availableInFlight())
	}

	// A third task freeing its slot still cannot allow another reserve because inFlight is exhausted.
	freed3 := make(chan struct{})
	wg.Go(func() {
		gate.run(func(freeSlot func()) {
			freeSlot()
			close(freed3)
			<-releaseWrite
		})
	})
	<-freed3

	if gate.reserve(ctx, 1, 5*time.Millisecond) != 0 {
		t.Fatal("expected reserve to be blocked by 2x in-flight bound")
	}

	gate.release(1) // release unused fourth slot
	close(releaseWrite)
	wg.Wait()

	if gate.availableSlots() != 2 || gate.availableInFlight() != 4 {
		t.Fatalf("final permits: slots=%d inFlight=%d, want 2/4", gate.availableSlots(), gate.availableInFlight())
	}
}

func TestSlotGateResize(t *testing.T) {
	t.Parallel()

	gate := newSlotGate(4)
	if got := gate.reserve(context.Background(), 4, time.Millisecond); got != 4 {
		t.Fatalf("reserve=%d, want 4", got)
	}
	gate.resize(4, 2)
	if gate.availableSlots() != -2 {
		t.Fatalf("availableSlots=%d, want -2", gate.availableSlots())
	}
	gate.release(2)
	if gate.availableSlots() != 0 {
		t.Fatalf("availableSlots=%d, want 0", gate.availableSlots())
	}
	gate.resize(2, 5)
	if gate.availableSlots() != 3 {
		t.Fatalf("availableSlots=%d, want 3", gate.availableSlots())
	}
	gate.release(2)
	if gate.availableSlots() != 5 || gate.availableInFlight() != 10 {
		t.Fatalf("final slots=%d inFlight=%d, want 5/10", gate.availableSlots(), gate.availableInFlight())
	}
}

func TestFixedExecutorLifecycle(t *testing.T) {
	t.Parallel()

	if _, err := NewFixedExecutor(0); !errors.Is(err, ErrConfiguration) {
		t.Fatalf("expected ConfigurationError for limit 0, got %v", err)
	}
	exec, err := NewFixedExecutor(2)
	if err != nil {
		t.Fatalf("NewFixedExecutor: %v", err)
	}
	lim, ok := exec.Limit()
	if !ok || lim != 2 {
		t.Fatalf("Limit=(%d, %v), want (2, true)", lim, ok)
	}

	ctx := context.Background()
	if got := exec.Reserve(ctx, 2, 10*time.Millisecond); got != 2 {
		t.Fatalf("Reserve=%d, want 2", got)
	}
	started := make(chan struct{})
	release := make(chan struct{})
	if err := exec.ExecuteWithSlot(func(freeSlot func()) {
		close(started)
		<-release
		freeSlot()
	}); err != nil {
		t.Fatalf("ExecuteWithSlot: %v", err)
	}
	<-started
	if exec.ActiveCount() != 1 {
		t.Fatalf("ActiveCount=%d, want 1", exec.ActiveCount())
	}

	exec.Shutdown()
	if err := exec.ExecuteWithSlot(func(func()) {}); !errors.Is(err, ErrExecutorShutdown) {
		t.Fatalf("expected ErrExecutorShutdown, got %v", err)
	}
	if exec.AwaitTermination(ctx, 10*time.Millisecond) {
		t.Fatal("expected AwaitTermination to time out while task runs")
	}
	close(release)
	if !exec.AwaitTermination(ctx, time.Second) {
		t.Fatal("expected AwaitTermination to succeed after task finishes")
	}
}

func TestResourceController(t *testing.T) {
	t.Parallel()

	sec := int64(time.Second)
	cfg := MustAdaptiveConcurrency(2, 32, WithCPUTarget(0.80), WithMemoryTarget(0.80))

	t.Run("GrowthUnderDemandAndHeadroom", func(t *testing.T) {
		var now int64 = 10 * sec
		ctrl := newResourceController(cfg, now)
		ctrl.claimed(2, 2, now)

		// First fresh sample warms up freshness (fresh=1 -> hold).
		now += sec / 2
		d := ctrl.tick(ResourceSample{CPU: 0.20, Heap: 0.20, System: math.NaN()}, 2, 2, now)
		if d.limit != 2 || d.reason != "hold" {
			t.Fatalf("tick1: got %+v, want hold at 2", d)
		}

		// Second fresh sample triggers resource headroom growth (min(16, max(1, (2+3)/4)) = 1 -> 3).
		now += sec / 2
		d = ctrl.tick(ResourceSample{CPU: 0.20, Heap: 0.20, System: math.NaN()}, 2, 2, now)
		if d.limit != 3 || d.reason != "resource headroom" {
			t.Fatalf("tick2: got %+v, want grow to 3", d)
		}

		// Without another full claim, demandUsed stays true so next tick holds.
		now += sec / 2
		d = ctrl.tick(ResourceSample{CPU: 0.20, Heap: 0.20, System: math.NaN()}, 3, 3, now)
		if d.limit != 3 || d.reason != "hold" {
			t.Fatalf("tick3: got %+v, want hold at 3", d)
		}
	})

	t.Run("MemoryEmergencyAndCPUReduction", func(t *testing.T) {
		var now int64 = 10 * sec
		ctrl := newResourceController(cfg, now)
		ctrl.limit = 20

		// Sustained high CPU for >= 1s triggers 20% reduction (20 -> 16).
		ctrl.tick(ResourceSample{CPU: 0.90, Heap: 0.20, System: math.NaN()}, 20, 20, now)
		now += sec
		d := ctrl.tick(ResourceSample{CPU: 0.90, Heap: 0.20, System: math.NaN()}, 20, 20, now)
		if d.limit != 16 || d.reason != "CPU target" {
			t.Fatalf("cpu reduction: got %+v, want limit=16 CPU target", d)
		}

		// Memory >= 0.95 triggers immediate drop to min (2).
		now += sec / 2
		d = ctrl.tick(ResourceSample{CPU: 0.20, Heap: 0.96, System: math.NaN()}, 16, 16, now)
		if d.limit != 2 || d.reason != "memory emergency" {
			t.Fatalf("memory emergency: got %+v, want limit=2 memory emergency", d)
		}
	})

	t.Run("IdleDecay", func(t *testing.T) {
		var now int64 = 10 * sec
		ctrl := newResourceController(cfg, now)
		ctrl.limit = 16
		now += 30 * sec
		d := ctrl.tick(ResourceSample{CPU: 0.10, Heap: 0.10, System: math.NaN()}, 0, 0, now)
		if d.limit != 2 || d.reason != "idle" {
			t.Fatalf("idle decay: got %+v, want limit=2 idle", d)
		}
	})

	t.Run("UnknownSignalReportedOnceAndDecays", func(t *testing.T) {
		var now int64 = 10 * sec
		ctrl := newResourceController(cfg, now)
		ctrl.limit = 12
		now += 5 * sec
		d := ctrl.tick(ResourceSample{CPU: math.NaN(), Heap: 0.20, System: math.NaN()}, 12, 12, now)
		if len(d.unavailable) != 1 || d.unavailable[0] != "CPU load" {
			t.Fatalf("expected unavailable=[CPU load], got %v", d.unavailable)
		}
		if d.limit != 9 || d.reason != "unknown resource signal" {
			t.Fatalf("unknown reduction: got %+v, want limit=9", d)
		}
		// Second tick should not re-report the same unavailable signal.
		now += sec
		d2 := ctrl.tick(ResourceSample{CPU: math.NaN(), Heap: 0.20, System: math.NaN()}, 9, 9, now)
		if len(d2.unavailable) != 0 {
			t.Fatalf("expected unavailable reported only once, got %v", d2.unavailable)
		}
	})
}

func TestAdaptiveExecutorWithFakeSampler(t *testing.T) {
	t.Parallel()

	sec := int64(time.Second)
	now := 10 * sec
	sample := ResourceSample{CPU: math.NaN(), Heap: 0.20, System: math.NaN()}
	var issues []string

	cfg := MustAdaptiveConcurrency(2, 16)
	exec := newAdaptiveExecutor(
		cfg,
		ResourceSamplerFunc(func(int64) ResourceSample { return sample }),
		func() int64 { return now },
		false,
		func(detail string) { issues = append(issues, detail) },
		nil,
	)
	defer exec.Shutdown()

	now += 5 * sec
	exec.adjustThreadCount()
	if len(issues) != 1 {
		t.Fatalf("expected 1 unavailable signal issue, got %d", len(issues))
	}

	// Switch to healthy sample and grow under full reservation + demand.
	sample = ResourceSample{CPU: 0.10, Heap: 0.10, System: math.NaN()}
	reserved := exec.Reserve(context.Background(), 2, time.Millisecond)
	if reserved != 2 {
		t.Fatalf("Reserve=%d, want 2", reserved)
	}
	exec.Claimed(2, 2)
	now += sec
	exec.adjustThreadCount()
	now += sec
	exec.adjustThreadCount()
	lim, ok := exec.Limit()
	if !ok || lim <= 2 {
		t.Fatalf("expected adaptive limit to grow above 2, got (%d, %v)", lim, ok)
	}
	exec.Release(reserved)
}

func TestAdaptiveExecutorInFlightHoldAndReduceClearsDemand(t *testing.T) {
	t.Parallel()

	sec := int64(time.Second)

	t.Run("saturated in-flight permits hold growth without blocking reduction", func(t *testing.T) {
		now := 10 * sec
		sample := ResourceSample{CPU: 0.10, Heap: 0.10, System: math.NaN()}
		cfg := MustAdaptiveConcurrency(2, 16)
		exec := newAdaptiveExecutor(
			cfg,
			ResourceSamplerFunc(func(int64) ResourceSample { return sample }),
			func() int64 { return now },
			false,
			nil,
			nil,
		)
		defer exec.Shutdown()

		// Fill all 4 in-flight permits (2x limit=2) by freeing slots on 2 tasks while holding outcome writes,
		// then reserving 2 more slots.
		releaseWrite := make(chan struct{})
		freed := make(chan struct{}, 2)
		if got := exec.Reserve(t.Context(), 2, time.Millisecond); got != 2 {
			t.Fatalf("Reserve #1 = %d, want 2", got)
		}
		for range 2 {
			if err := exec.ExecuteWithSlot(func(freeSlot func()) {
				freeSlot()
				freed <- struct{}{}
				<-releaseWrite
			}); err != nil {
				t.Fatalf("ExecuteWithSlot: %v", err)
			}
		}
		<-freed
		<-freed

		reserved2 := exec.Reserve(t.Context(), 2, time.Millisecond)
		if reserved2 != 2 || exec.gate.availableInFlight() != 0 {
			t.Fatalf("reserved2=%d availableInFlight=%d, want 2/0", reserved2, exec.gate.availableInFlight())
		}

		// Step in 500ms ticks across 15s (30 ticks) without fresh claim demand:
		// demand probing must hold while in-flight permits are completely exhausted.
		for range 30 {
			now += int64(500 * time.Millisecond)
			exec.adjustThreadCount()
		}
		if lim, _ := exec.Limit(); lim != 2 {
			t.Fatalf("limit probed to %d while in-flight permits were exhausted, want 2", lim)
		}

		// Once outcome writes finish (in-flight > 0), demand probing resumes.
		close(releaseWrite)
		deadline := time.Now().Add(time.Second)
		for exec.gate.availableInFlight() <= 0 && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
		for range 12 {
			now += int64(500 * time.Millisecond)
			exec.adjustThreadCount()
		}
		if lim, _ := exec.Limit(); lim <= 2 {
			t.Fatalf("expected limit to probe above 2 after in-flight permits freed, got %d", lim)
		}
		exec.Release(reserved2)
	})

	t.Run("reduce clears stale demand", func(t *testing.T) {
		var now int64 = 10 * sec
		cfg := MustAdaptiveConcurrency(2, 32, WithCPUTarget(0.80), WithMemoryTarget(0.80))
		ctrl := newResourceController(cfg, now)
		ctrl.limit = 16
		ctrl.claimed(16, 16, now)

		// Trigger CPU reduction at t=11s; stale demand from t=10s must be cleared.
		ctrl.tick(ResourceSample{CPU: 0.92, Heap: 0.20, System: math.NaN()}, 16, 16, now)
		now += sec
		d := ctrl.tick(ResourceSample{CPU: 0.92, Heap: 0.20, System: math.NaN()}, 16, 16, now)
		if d.reason != "CPU target" || ctrl.demand.set {
			t.Fatalf("after reduction: reason=%q demand.set=%v, want CPU target / false", d.reason, ctrl.demand.set)
		}
	})
}

func TestOSResourceSamplerCgroupAndFallbacks(t *testing.T) {
	t.Parallel()

	sec := int64(time.Second)
	writeFile := func(t *testing.T, path, content string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	t.Run("cgroup v2 CPU and memory with ancestor limit", func(t *testing.T) {
		root := t.TempDir()
		cgRoot := filepath.Join(root, "cgroup")
		procCG := filepath.Join(root, "self_cgroup")
		writeFile(t, procCG, "0::/kubepods/pod1/container\n")
		// Leaf has unlimited ("max"), parent pod1 has 2 cores and 1 GiB limit.
		writeFile(t, filepath.Join(cgRoot, "kubepods/pod1/container/cpu.max"), "max 100000\n")
		writeFile(t, filepath.Join(cgRoot, "kubepods/pod1/container/memory.max"), "max\n")
		writeFile(t, filepath.Join(cgRoot, "kubepods/pod1/cpu.max"), "200000 100000\n")
		writeFile(t, filepath.Join(cgRoot, "kubepods/pod1/cpu.stat"), "usage_usec 1000000\n")
		writeFile(t, filepath.Join(cgRoot, "kubepods/pod1/memory.max"), "1000000\n")
		writeFile(t, filepath.Join(cgRoot, "kubepods/pod1/memory.current"), "400000\n")

		s := newOSResourceSamplerWithPaths(MemorySignalHeapAndSystem, cgRoot, procCG, "", "", nil, 10*sec)
		// Advance 1s wall time and 1.0s CPU time across 2 cores -> 0.50 CPU utilization.
		writeFile(t, filepath.Join(cgRoot, "kubepods/pod1/cpu.stat"), "usage_usec 2000000\n")
		sample := s.Sample(11 * sec)
		if math.Abs(sample.CPU-0.50) > 0.001 {
			t.Fatalf("cgroup v2 CPU = %v, want 0.50", sample.CPU)
		}
		if math.Abs(sample.System-0.40) > 0.001 {
			t.Fatalf("cgroup v2 System memory = %v, want 0.40", sample.System)
		}
	})

	t.Run("cgroup CPU quota is capped at GOMAXPROCS", func(t *testing.T) {
		root := t.TempDir()
		cgRoot := filepath.Join(root, "cgroup")
		procCG := filepath.Join(root, "self_cgroup")
		writeFile(t, procCG, "0::/kubepods/pod1\n")
		// 4-core cgroup quota while GOMAXPROCS is capped at 2.
		writeFile(t, filepath.Join(cgRoot, "kubepods/pod1/cpu.max"), "400000 100000\n")
		writeFile(t, filepath.Join(cgRoot, "kubepods/pod1/cpu.stat"), "usage_usec 1000000\n")

		s := newOSResourceSamplerWithPaths(MemorySignalHeap, cgRoot, procCG, "", "", nil, 10*sec)
		s.maxProcsFn = func() int { return 2 }
		// Advance 1s wall time and 1.0s CPU time across 2 schedulable cores -> 0.50 (not 0.25).
		writeFile(t, filepath.Join(cgRoot, "kubepods/pod1/cpu.stat"), "usage_usec 2000000\n")
		sample := s.Sample(11 * sec)
		if math.Abs(sample.CPU-0.50) > 0.001 {
			t.Fatalf("capped cgroup v2 CPU = %v, want 0.50", sample.CPU)
		}
	})

	t.Run("cgroup v1 CPU and memory", func(t *testing.T) {
		root := t.TempDir()
		cgRoot := filepath.Join(root, "cgroup")
		procCG := filepath.Join(root, "self_cgroup")
		writeFile(t, procCG, "4:cpu,cpuacct:/docker/abc\n6:memory:/docker/abc\n")
		writeFile(t, filepath.Join(cgRoot, "cpu,cpuacct/docker/abc/cpu.cfs_quota_us"), "100000\n")
		writeFile(t, filepath.Join(cgRoot, "cpu,cpuacct/docker/abc/cpu.cfs_period_us"), "100000\n")
		writeFile(t, filepath.Join(cgRoot, "cpu,cpuacct/docker/abc/cpuacct.usage"), "500000000\n")
		writeFile(t, filepath.Join(cgRoot, "memory/docker/abc/memory.limit_in_bytes"), "2000000\n")
		writeFile(t, filepath.Join(cgRoot, "memory/docker/abc/memory.usage_in_bytes"), "1500000\n")

		s := newOSResourceSamplerWithPaths(MemorySignalHeapAndSystem, cgRoot, procCG, "", "", nil, 10*sec)
		// Advance 2s wall time and 0.5s CPU time across 1 core -> 0.25 CPU utilization.
		writeFile(t, filepath.Join(cgRoot, "cpu,cpuacct/docker/abc/cpuacct.usage"), "1000000000\n")
		sample := s.Sample(12 * sec)
		if math.Abs(sample.CPU-0.25) > 0.001 {
			t.Fatalf("cgroup v1 CPU = %v, want 0.25", sample.CPU)
		}
		if math.Abs(sample.System-0.75) > 0.001 {
			t.Fatalf("cgroup v1 System memory = %v, want 0.75", sample.System)
		}
	})

	t.Run("cgroup v2 memory excludes reclaimable inactive_file page cache", func(t *testing.T) {
		root := t.TempDir()
		cgRoot := filepath.Join(root, "cgroup")
		procCG := filepath.Join(root, "self_cgroup")
		writeFile(t, procCG, "0::/kubepods/pod1\n")
		writeFile(t, filepath.Join(cgRoot, "kubepods/pod1/memory.max"), "500000\n")
		writeFile(t, filepath.Join(cgRoot, "kubepods/pod1/memory.current"), "450000\n")
		writeFile(t, filepath.Join(cgRoot, "kubepods/pod1/memory.stat"), "anon 150000\ninactive_file 300000\nactive_file 0\n")

		s := newOSResourceSamplerWithPaths(MemorySignalHeapAndSystem, cgRoot, procCG, "", "", nil, 10*sec)
		sample := s.Sample(11 * sec)
		if math.Abs(sample.System-0.30) > 0.001 {
			t.Fatalf("cgroup v2 working-set memory = %v, want 0.30", sample.System)
		}

		// Clamp at 0 when inactive_file exceeds memory.current.
		writeFile(t, filepath.Join(cgRoot, "kubepods/pod1/memory.stat"), "inactive_file 600000\n")
		clamped := newOSResourceSamplerWithPaths(MemorySignalHeapAndSystem, cgRoot, procCG, "", "", nil, 10*sec).Sample(11 * sec)
		if clamped.System != 0 {
			t.Fatalf("cgroup v2 clamped memory = %v, want 0", clamped.System)
		}
	})

	t.Run("cgroup v1 memory excludes reclaimable total_inactive_file page cache", func(t *testing.T) {
		root := t.TempDir()
		cgRoot := filepath.Join(root, "cgroup")
		procCG := filepath.Join(root, "self_cgroup")
		writeFile(t, procCG, "6:memory:/docker/abc\n")
		writeFile(t, filepath.Join(cgRoot, "memory/docker/abc/memory.limit_in_bytes"), "2000000\n")
		writeFile(t, filepath.Join(cgRoot, "memory/docker/abc/memory.usage_in_bytes"), "1900000\n")
		writeFile(t, filepath.Join(cgRoot, "memory/docker/abc/memory.stat"), "cache 1400000\ninactive_file 1100000\ntotal_inactive_file 1300000\n")

		s := newOSResourceSamplerWithPaths(MemorySignalHeapAndSystem, cgRoot, procCG, "", "", nil, 10*sec)
		sample := s.Sample(11 * sec)
		if math.Abs(sample.System-0.30) > 0.001 {
			t.Fatalf("cgroup v1 working-set memory = %v, want 0.30", sample.System)
		}

		// Fall back to inactive_file when total_inactive_file is absent.
		writeFile(t, filepath.Join(cgRoot, "memory/docker/abc/memory.stat"), "inactive_file 1100000\n")
		fallback := newOSResourceSamplerWithPaths(MemorySignalHeapAndSystem, cgRoot, procCG, "", "", nil, 10*sec).Sample(11 * sec)
		if math.Abs(fallback.System-0.40) > 0.001 {
			t.Fatalf("cgroup v1 fallback working-set memory = %v, want 0.40", fallback.System)
		}
	})

	t.Run("cross-platform runtime/metrics CPU fallback", func(t *testing.T) {
		totalSec := 10.0
		idleSec := 8.0
		s := newOSResourceSamplerWithPaths(MemorySignalHeap, "", "", "", "", func() (float64, float64, bool) {
			return totalSec, idleSec, true
		}, 10*sec)
		// Advance 4.0 total CPU-seconds with 2.8 idle CPU-seconds -> (4.0 - 2.8) / 4.0 = 0.30 utilization.
		totalSec += 4.0
		idleSec += 2.8
		sample := s.Sample(12 * sec)
		if math.Abs(sample.CPU-0.30) > 0.001 {
			t.Fatalf("runtime/metrics fallback CPU = %v, want 0.30", sample.CPU)
		}
		// Between GC cycles counters do not advance; sampler reuses the last valid ratio.
		held := s.Sample(13 * sec)
		if math.Abs(held.CPU-0.30) > 0.001 {
			t.Fatalf("runtime/metrics unchanged tick CPU = %v, want 0.30", held.CPU)
		}
		if !validSignal(sample.Heap) {
			t.Fatalf("expected valid Go heap signal, got %v", sample.Heap)
		}
	})

	t.Run("real runtime/metrics CPU reader excludes idle time", func(t *testing.T) {
		runtime.GC()
		s := newOSResourceSamplerWithPaths(MemorySignalHeap, "", "", "", "", readRuntimeCPUTimes, time.Now().UnixNano())
		time.Sleep(30 * time.Millisecond)
		runtime.GC()
		sample := s.Sample(time.Now().UnixNano())
		if !validSignal(sample.CPU) {
			t.Fatalf("expected valid runtime/metrics CPU sample, got %v", sample.CPU)
		}
		// Previously reading only /cpu/classes/total:cpu-seconds reported ~1.0 even while idle.
		if sample.CPU >= 0.90 {
			t.Fatalf("idle process reported CPU = %v, expected < 0.90 (idle time must be excluded)", sample.CPU)
		}
	})
}
