# Changelog

Every release has one section here, titled `## [X.Y.Z] - YYYY-MM-DD`. The
release workflow publishes that section as the release notes and refuses a
release without it.

## [Unreleased]

### Changed

- Cron schedules with both day of month and day of week restricted (neither field is `*`, for example `0 0 13 * 5`) now fire when either field matches, matching standard Unix cron and `bth4j`. In 1.0.0 and 1.0.1 both fields had to match, so existing schedules that restrict both day fields will fire on every matching day of month and every matching weekday instead of only their intersection.
- Cron Sunday grammar and rolling upgrades: `internal/cron` now accepts ranges ending at Sunday (`FRI-SUN`, `5-0`, `5-7`) and `7/n` steps (`7/2`, equivalent to `0/2`) alongside `SUN-TUE` and `0-2`, rejects reversed wrap-around ranges (`WED-MON`, `7-2`, `22-2`), and searches up to 40 years ahead for leap-day schedules. During a rolling upgrade, `bth4go` 1.0.1 and 1.0.0 runners mark `FRI-SUN`, `5-0`, and `7/2` as `schedule-broken` (moving `nextFireAt` ahead by at least an hour), and `bth4j` 5.0.2 and older runners in a shared store mark `SUN-TUE` and `5-0` as `schedule-broken`; upgrade all older runners before registering those forms, or write `5-6,0`, `0-2`, and `0/2` during the rollout.
- `WithServiceCheckInterval` is deprecated in favor of `WithScheduledTaskCheckInterval`.

### Added

- SQLite: `sqlite.WithPreparedStatements(bool)` (false by default) opts in to reusing prepared statements across rows within `EnqueueAll` and `AckAll` batch transactions.
- Adaptive executor: `AdaptiveExecutor` reads container CPU and memory usage from Linux cgroup v2 and v1 (subtracting reclaimable `inactive_file` / `total_inactive_file` page cache from memory usage) and falls back to Go `runtime/metrics` across platforms (excluding `/cpu/classes/idle:cpu-seconds`).
- Benchmarks: repeatable core, store, cron, OTel, and admin HTTP benchmarks under `benchmark/`.

### Fixed

- Runner and execution: `TaskContext.Progress`, `ClearProgress`, and `Step` mark lease loss when the store reports a lost lease; post-attempt outcome writes switch to a 5-second detached timeout only after `leaseCtx` is cancelled; non-panic task errors omit stack capture; runner shutdown re-awaits in-flight maintenance work after cancelling leases; and unpoliced multi-queue claim shares split evenly while keeping each queue's cap at the full batch size.
- Adaptive executor: demand-probe concurrency growth triggers only while in-flight capacity is available, `reduce()` clears demand recorded before a reduction, and `adjustableSemaphore` allocates wake-up notification channels lazily when a caller parks.
- Stores, metrics, and dashboard: `postgres` `Claim` logs a warning and returns already-leased readable rows if `endLeases` fails; `redis` Lua scripts guard `tonumber(...)` conversions against nil values; `otel` increments `bth4j.tasks.finished` with `result="died"` alongside `result="lease_lost"` when `EventLeaseExpired` has `Dead == true`; and dashboard helpers tolerate missing failure types and cap JSON indentation depth and length.

### Security

- Admin HTTP: POST body reads run under `WithClientTimeout` and `http.MaxBytesReader` behind dedicated pre-handler body semaphores (`min(maxConcurrentRequests, 16)` for `/api/v1/session`, including percent-encoded paths, and `maxConcurrentRequests` for authenticated mutations) before acquiring a request slot; oversized or unread request bodies close the connection cleanly; `WithBearerToken` logs a startup warning for tokens shorter than 32 bytes; bearer authentication refusal logs are rate-limited per client IP; and operator action audit logs include `from <client-ip>`.

## [1.0.1] - 2026-12-20

- Updated module path and internal imports from `github.com/BonfireTrunk/bth4go` to `github.com/bonfirecraft/bth4go`.
- Pinned shared GitHub Actions workflows to `bonfirecraft/.github@v2.0.0`.

## [1.0.0] - 2026-12-09

- Initial Go 1.27 port of `bth4j` 5.0.2, schema- and wire-compatible across
  SQLite (schema v2), PostgreSQL (schema v4), Redis/Valkey (schema v8),
  `/api/v1` admin HTTP and OpenTelemetry metrics.
- Core runtime and SPI (`bth`, `spi`, `internal/*`): `TaskClient`,
  `BackgroundRunner`, `ProcessorRegistry`, generic `TaskType[T]` and durable
  `Step[R]`, functional `Enqueue`/`Request` options, `FixedExecutor` and
  `AdaptiveExecutor`, batched task acknowledgements, weighted/capped `QueuePolicy`, exponential
  and named `RetryPolicy`, 5-field DST-aware Unix cron and fixed-delay
  schedules with portable `ZoneId` parsing, and `AdminOps`.
- Stores: `sqlite` (`database/sql`, zero runtime driver lock-in, `EnqueueTx`),
  `postgres` (`pgx/v5`, advisory-lock `Init`, `FOR UPDATE SKIP LOCKED` claims,
  `EnqueueTx`), and `redis` (`go-redis/v9`, 37 Lua scripts including atomic
  `PAUSE_QUEUE`, damaged schedule and runner hash isolation, non-numeric key
  holder handling).
- Test doubles and contract suites (`bthtest`, `storetest`): `InMemoryStore`,
  `MutableClock`, `StoreContract`, `RunnerContract`, `FaultContract` and
  `RunnerFaultContract`.
- Admin HTTP and dashboard (`adminhttp`, `dashboard`): `/api/v1` server on
  `net/http` with salted SHA3-384 session and bearer authentication,
  `X-CSRF-Token`, `Content-Type: application/json` request body enforcement
  (`415`), `Sec-Fetch-Site` cross-site sign-in checks (`403`), dual
  IP/username login throttling, per-phase `WithClientTimeout` (10s default)
  and `WithMaxConcurrentRequests` (64 default), `Referrer-Policy: no-referrer`,
  and embedded static Vue 3 operator dashboard (`dashboard.FS()`).
- OpenTelemetry metrics (`otel`, package `bthotel`): `TaskObserver` counters
  and histograms plus `BindRunner` and TTL-cached `BindAdmin` gauges.
