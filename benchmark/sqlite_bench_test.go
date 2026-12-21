package benchmark_test

import (
	"context"
	"database/sql"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"

	"github.com/bonfirecraft/bth4go"
	"github.com/bonfirecraft/bth4go/spi"
	"github.com/bonfirecraft/bth4go/sqlite"
	_ "modernc.org/sqlite"
)

func sqliteDSN(path string, params ...string) string {
	return "file:" + filepath.ToSlash(path) + "?" + strings.Join(params, "&")
}

func BenchmarkSQLiteEnqueueAll100(b *testing.B) {
	runSQLiteEnqueueAll100(b, false)
}

func BenchmarkSQLiteEnqueueAll100Prepared(b *testing.B) {
	runSQLiteEnqueueAll100(b, true)
}

func runSQLiteEnqueueAll100(b *testing.B, prepared bool) {
	b.Helper()
	ctx := b.Context()
	dbPath := filepath.Join(b.TempDir(), "bench.db")
	db, err := sql.Open("sqlite", sqliteDSN(dbPath,
		"_pragma=busy_timeout(5000)",
		"_pragma=journal_mode(WAL)",
		"_pragma=synchronous(NORMAL)",
	))
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = db.Close() })
	store, err := sqlite.NewStore(db, "bench", sqlite.WithPreparedStatements(prepared))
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
	tt, err := bth.NewVoidTaskType("bench-sqlite-batch")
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

func BenchmarkSQLiteThroughputWALNormal(b *testing.B) {
	runSQLiteThroughput(b, 5_000, "NORMAL", false)
}

func BenchmarkSQLiteThroughputWALNormalPrepared(b *testing.B) {
	runSQLiteThroughput(b, 5_000, "NORMAL", true)
}

func BenchmarkSQLiteThroughputWALFull(b *testing.B) {
	runSQLiteThroughput(b, 2_000, "FULL", false)
}

func runSQLiteThroughput(b *testing.B, taskCount int, syncMode string, prepared bool) {
	b.Helper()
	runStoreThroughput(b, taskCount, false, func(ctx context.Context, _ int) (spi.FullStore, func(), error) {
		dbPath := filepath.Join(b.TempDir(), "tp.db")
		db, err := sql.Open("sqlite", sqliteDSN(dbPath,
			"_pragma=busy_timeout(5000)",
			"_pragma=journal_mode(WAL)",
			"_pragma=synchronous("+syncMode+")",
		))
		if err != nil {
			return nil, nil, err
		}
		store, err := sqlite.NewStore(db, "tp", sqlite.WithPreparedStatements(prepared))
		if err != nil {
			_ = db.Close()
			return nil, nil, err
		}
		if err := store.Init(ctx); err != nil {
			_ = db.Close()
			return nil, nil, err
		}
		return store, func() { _ = db.Close() }, nil
	})
}
