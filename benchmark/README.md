# Benchmarks

Repeatable Go microbenchmarks and end-to-end throughput benchmarks for `bth4go`.

## Running

Run all local benchmarks (core, SQLite, cron, SPI codecs, OpenTelemetry observer, admin HTTP):

```bash
go test -run=^$ -bench=. -benchmem ./benchmark
```

Run throughput benchmarks with a fixed iteration count:

```bash
go test -run=^$ -bench='BenchmarkSQLite|BenchmarkThroughput' -benchmem -benchtime=3x -count=3 ./benchmark
```

## Redis / Valkey benchmarks

Redis/Valkey benchmarks skip automatically unless `BTH_REDIS_ADDR` is set:

```bash
BTH_REDIS_ADDR=127.0.0.1:6379 go test -run=^$ -bench=BenchmarkRedis -benchmem -benchtime=3x -count=3 ./benchmark
```

Each benchmark run uses an isolated namespace and deletes its keys on completion.
