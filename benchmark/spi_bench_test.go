package benchmark_test

import (
	"testing"
	"time"

	"github.com/bonfirecraft/bth4go/spi"
)

func BenchmarkSPIDecodeHeaders(b *testing.B) {
	raw, err := spi.EncodeHeaders(map[string]string{
		"traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
		"tenant":      "acme",
		"source":      "checkout",
		"priority":    "high",
	})
	if err != nil || raw == nil {
		b.Fatalf("EncodeHeaders: %v", err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if _, err := spi.DecodeHeaders(*raw); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkSPIDecodeSteps(b *testing.B) {
	now := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	res1 := `{"charge_id":"ch_123456","amount":4999}`
	res2 := `{"receipt_id":"rcpt_987654","sent":true}`
	raw, err := spi.EncodeSteps(map[string]spi.StepResult{
		"charge":  {At: now, Result: &res1},
		"receipt": {At: now.Add(time.Second), Result: &res2},
		"audit":   {At: now.Add(2 * time.Second)},
	})
	if err != nil || raw == nil {
		b.Fatalf("EncodeSteps: %v", err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if _, err := spi.DecodeSteps(*raw); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkSPIDecodeFailures(b *testing.B) {
	now := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	typ := "net/http.TimeoutError"
	msg := "context deadline exceeded while calling downstream payment service"
	raw, err := spi.EncodeFailures([]spi.FailureInfo{
		{Attempt: 1, At: &now, Type: &typ, Message: &msg},
		{Attempt: 2, At: &now, Type: &typ, Message: &msg},
		{Attempt: 3, At: &now, Type: &typ, Message: &msg},
	})
	if err != nil || raw == nil {
		b.Fatalf("EncodeFailures: %v", err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if _, err := spi.DecodeFailures(*raw); err != nil {
			b.Fatal(err)
		}
	}
}
