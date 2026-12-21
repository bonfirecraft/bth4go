package benchmark_test

import (
	"context"
	"testing"
	"time"

	"github.com/bonfirecraft/bth4go"
	bthotel "github.com/bonfirecraft/bth4go/otel"
	"github.com/bonfirecraft/bth4go/spi"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
)

func BenchmarkOTelTaskObserverSucceeded(b *testing.B) {
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	b.Cleanup(func() { _ = provider.Shutdown(context.Background()) })

	obs, err := bthotel.NewTaskObserver(provider.Meter("bthotel-bench"))
	if err != nil {
		b.Fatal(err)
	}
	view := bth.NewTaskView(spi.TaskRecord{ID: 42, QueueID: 1, TypeID: 1}, "default", "send-email")
	ev := bth.EventSucceeded{Task: view, RunTime: 12 * time.Millisecond, Outcome: bth.OutcomeApplied}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		obs.OnEvent(ev)
	}
}
