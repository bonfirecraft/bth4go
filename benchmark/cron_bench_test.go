package benchmark_test

import (
	"testing"
	"time"

	"github.com/bonfirecraft/bth4go/internal/cron"
)

func BenchmarkCronNextUTC(b *testing.B) {
	after := time.Date(2026, 1, 15, 10, 20, 0, 0, time.UTC)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if _, ok, err := cron.Next("*/5 9-17 * * MON-FRI", after, time.UTC); err != nil || !ok {
			b.Fatalf("Next failed: ok=%v err=%v", ok, err)
		}
	}
}

func BenchmarkCronNextDST(b *testing.B) {
	berlin, err := time.LoadLocation("Europe/Berlin")
	if err != nil {
		b.Fatal(err)
	}
	after := time.Date(2026, 3, 28, 12, 0, 0, 0, time.UTC)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if _, ok, err := cron.Next("30 2 * * *", after, berlin); err != nil || !ok {
			b.Fatalf("Next failed: ok=%v err=%v", ok, err)
		}
	}
}

func BenchmarkCronNextParallel(b *testing.B) {
	after := time.Date(2026, 1, 15, 10, 20, 0, 0, time.UTC)
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, ok, err := cron.Next("0 9 * * FRI-SUN", after, time.UTC); err != nil || !ok {
				b.Fatalf("Next failed: ok=%v err=%v", ok, err)
			}
		}
	})
}

func BenchmarkCronValidate(b *testing.B) {
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if err := cron.Validate("0 9 * * FRI-SUN"); err != nil {
			b.Fatal(err)
		}
	}
}
