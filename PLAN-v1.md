# Plan: go-autumn-kafka v1.0.0 breaking refactor — STATUS: EXECUTED ✅

Goal: release a v1.0.0 that (a) drops the `pkg/` layout, (b) removes the legacy
go-autumn-config setup in favour of the sibling-lib pattern (go-autumn-slog),
(c) hides sarama from the public API so consuming services never need it as a
direct dependency, and (d) matches the design conventions of
go-autumn-slog / go-autumn-web / go-autumn-synchronization.

Decisions (settled):

1. Package lives at the **repo root** (import `github.com/Roshick/go-autumn-kafka`,
   package name `kafka`) — same shape as go-autumn-slog.
2. Keep the raw-sarama escape hatch (`WithTuning`), deliberately awkward so
   nobody builds a hard dependency on it.
3. Introduce a named `ReceiveCallback` type (still generic via the consumer's
   type parameter; no sarama involved).

## 1. Layout — drop `pkg/` ✅

Moved everything from `pkg/kafka/` to the repo root:

```
config.go consumer.go producer_sync.go producer_async.go scramclient.go option.go *_test.go README.md go.mod
```

Import is now `import "github.com/Roshick/go-autumn-kafka"` (used as
`kafka.CreateSyncProducer...`). Pure `git mv`, no API change in this step.
(`sarama.go` was later deleted in step 3.)

## 2. Config — legacy setup removed, slog pattern adopted ✅

**Deleted:**

- `DefaultConfigImpl`, `NewDefaultConfig`, `ConfigItems()`, `ObtainValues(getter)`
- The DEPRECATED section (`ParseTopicConfigs` and its `auconfigenv` usage)
- Deps `StephanHCB/go-autumn-config-api` and `StephanHCB/go-autumn-config-env`

**Added:** `github.com/caarlos0/env/v11` (same as go-autumn-slog).

**Shipped shape:**

```go
type Config struct {
    Topics map[string]TopicConfig `env:"KAFKA_TOPICS_CONFIG" envDefault:"{}"`
}

func NewConfig() *Config
func (c *Config) ObtainValuesFromEnv() error
func (c *Config) TopicConfig(key string) (TopicConfig, bool) // accessor
```

- Note: the field is `Topics`, not `TopicConfigs` — a struct may not have a
  field and a method with the same name, so the accessor kept the singular
  name `TopicConfig(key)`.
- `ObtainValuesFromEnv` uses `env.ParseWithOptions` with a `reflect.Type`
  FuncMap parser for `map[string]TopicConfig` (JSON) — same contract as the
  old `KAFKA_TOPICS_CONFIG` JSON blob, so existing service env values keep
  working; missing env defaults to `{}`.
- `TopicConfig` keeps `PasswordEnvVar` (documented way to avoid inline
  secrets; env var wins over inline password). Validation moved into the
  config layer with clear errors (empty password env var, empty inline
  password, invalid JSON, invalid auth type).
- **`TopicConfig.AuthType` is a plain `string`** (`PLAIN` / `SCRAM-SHA-256` /
  `SCRAM-SHA-512`, default `PLAIN`) — one less sarama type in the public
  surface.
- `buildClientConfig(topicConfig TopicConfig) (*sarama.Config, error)` is the
  internal bridge: sets SASL (disabled when no credentials), auth mechanism,
  and the xdg-go SCRAM client generators.

## 3. Hide sarama — functional options + callbacks ✅

- **`*sarama.Config` presets are gone** from `CreateSyncProducer`,
  `CreateAsyncProducer` and `CreateConsumer`. Replaced by variadic options:

  ```go
  type Option interface { apply(*clientConfigurator) } // unexported internals

  kafka.WithTuning(func(*sarama.Config))  // escape hatch; deliberately ugly, the ONLY sarama leak
  kafka.WithAzureEventHub()               // replaces the deleted CreateAzureEventHubConfig()
  kafka.WithCompression(kafka.CompressionGzip) // our own string-typed enum, no sarama type leaks
  ```

  `clientConfigurator` is the internal target of an `Option`: it owns the
  `*sarama.Config` **plus** the async delivery callbacks, so one option type
  serves all three constructors. The sync producer and consumer apply options
  through the thin `applyOptions(clientConfig, opts...)` wrapper and ignore
  callbacks.

- **`Compression` is a public string enum** (`none`/`gzip`/`snappy`/`lz4`/
  `zstd`) mapped internally to `sarama.CompressionCodec`, so consumers never
  touch the sarama type.

- **`AsyncProducer.Successes()/Errors()` channels are gone**, replaced by
  options:

  ```go
  kafka.OnDeliverySuccess(func(ctx context.Context, info kafka.DeliveryResult))
  kafka.OnDeliveryError(func(ctx context.Context, err error))

  type DeliveryResult struct {
      Topic     string
      Partition int32
      Offset    int64
      Key       *string
  }
  ```

  One internal goroutine (`drainResults`) drains both sarama channels until
  they are closed by `Close()`; with no callback registered, outcomes go to
  the logger instead. `Close()` flushes via sarama and joins the drain
  goroutine.

- **`scramclient.go` became fully internal**: `xdgScramClient` struct and
  `newSha256ScramClient` / `newSha512ScramClient` are unexported.

Net result: a consuming service no longer needs sarama as a direct require
(aside from the `WithTuning` escape hatch); renovate bumps it centrally in
this repo, making version skew structurally impossible.

## 4. Public API after v1 (the whole thing) ✅

```go
type TopicConfig struct {
    Topic         string
    Brokers       []string
    Username      string
    Password      string
    ConsumerGroup *string
    AuthType      string   // PLAIN | SCRAM-SHA-256 | SCRAM-SHA-512, default PLAIN
}

type ReceiveCallback[E any] // func(ctx, key *string, event *E, timestamp time.Time) error
type Option
type Compression string
type DeliveryResult struct { Topic string; Partition int32; Offset int64; Key *string }

func NewConfig() *Config
func (c *Config) ObtainValuesFromEnv() error
func (c *Config) TopicConfig(key string) (TopicConfig, bool)

func WithAzureEventHub() Option
func WithCompression(compression Compression) Option
func WithTuning(tune func(*sarama.Config)) Option
func OnDeliverySuccess(callback func(ctx context.Context, info DeliveryResult)) Option
func OnDeliveryError(callback func(ctx context.Context, err error)) Option

func CreateSyncProducer[V any](ctx context.Context, topicConfig TopicConfig, opts ...Option) (*SyncProducer[V], error)
func CreateAsyncProducer[V any](ctx context.Context, topicConfig TopicConfig, opts ...Option) (*AsyncProducer[V], error)
func CreateConsumer[E any](ctx context.Context, topicConfig TopicConfig, receiveCallback ReceiveCallback[E], opts ...Option) (*Consumer[E], error)

func (p *SyncProducer[V])   Produce(ctx context.Context, key *string, value *V) error
func (p *SyncProducer[V])   Close(ctx context.Context)
func (p *AsyncProducer[V])  Produce(ctx context.Context, key *string, value *V) error
func (p *AsyncProducer[V])  Close(ctx context.Context)
func (c *Consumer[E])       Close(ctx context.Context)
```

Existing semantics preserved: context-aware produce, SASL optional
(disabled when no credentials), consumer marks poison messages as processed,
nil key when the record has no key, panic recovery in the consumer loop.

Cosmetic fixes folded in: unified the `SyncProducer.Close` receiver type param
(`E` -> `V`); removed the unused `closeCtx` field; simplified
`mergeConfigWithPreset` (all callers passed a nil preset) into
`buildClientConfig`.

## 5. Execution order (branch `v1-breaking-refactor`) — ALL STEPS DONE ✅

1. ✅ `refactor!: move pkg/kafka to repo root` — pure `git mv` (629ce37)
2. ✅ `refactor!: replace go-autumn-config with caarlos0/env` — config.go
   rework, tests ported (6e7657e)
3. ✅ `refactor!: functional options, sarama hidden from API` — producers,
   consumer, `sarama.go` deleted, `scramclient.go` made internal,
   `option.go` added (a296d51)
4. ✅ `refactor!: delivery callbacks instead of channels` — async producer
   rework with `DeliveryResult` + `drainResults` (fe3db21)
5. ✅ `docs: rewrite README for v1` — full rewrite (import paths, config,
   options table, async delivery, "Migrating from 0.x" for the ~20 services)
   (678bd88)
6. ✅ Verify — `gofmt -l` clean, `go build ./...`, `go vet ./...`,
   `go test ./...` all green; `go mod tidy` no-op; `go-autumn-config-*` gone
   from go.mod/go.sum (0 occurrences)

## 6. Versioning / release — ready for semantic-release

- Breaking changes carried as `refactor!:` commits — semantic-release cuts
  **v1.0.0** from 0.x. No `/v2` path suffix needed (module path stays
  `github.com/Roshick/go-autumn-kafka`).
- README carries the "Migrating from 0.x" guide so services can update in
  one pass: import path, config bootstrap, tuning options, async delivery,
  consumer callback.
- Remaining (outside this branch): merge `v1-breaking-refactor` to `main`
  and let semantic-release tag v1.0.0.

## Known open item (low risk)

- The async drain loop (`for successes != nil || failures != nil`) relies on
  sarama closing both channels during `Close()`; if that ever changes,
  `Close()` would block on the drain WaitGroup. Not exercised by tests (no
  broker available).
- The `ctx` parameter of `CreateSyncProducer` is currently unused (kept for
  API symmetry with the async producer and consumer).