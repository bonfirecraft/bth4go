package benchmark_test

import (
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/bonfirecraft/bth4go"
	"github.com/bonfirecraft/bth4go/adminhttp"
	"github.com/bonfirecraft/bth4go/bthtest"
)

func BenchmarkAdminHTTPBearerOverview(b *testing.B) {
	ctx := b.Context()
	store := bthtest.NewInMemoryStore()
	if err := store.Init(ctx); err != nil {
		b.Fatal(err)
	}
	client, err := bth.NewClient(ctx, store, bth.WithClientLogger(slog.New(slog.DiscardHandler)))
	if err != nil {
		b.Fatal(err)
	}
	token := strings.Repeat("k", 32)
	srv, err := adminhttp.NewServer(client.Admin(),
		adminhttp.WithBearerToken("bench", token, adminhttp.RoleViewer),
		adminhttp.WithLogger(slog.New(slog.DiscardHandler)),
		adminhttp.WithAuditLogger(slog.New(slog.DiscardHandler)),
	)
	if err != nil {
		b.Fatal(err)
	}
	handler := srv.Handler()

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		req := httptest.NewRequest(http.MethodGet, "/api/v1/overview", nil)
		req.Header.Set("Authorization", "Bearer "+token)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			b.Fatalf("status = %d, want 200", rec.Code)
		}
	}
}
