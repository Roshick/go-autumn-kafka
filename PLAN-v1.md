# Plan: go-autumn-kafka v1.0.0 breaking refactor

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

## 1. Layout — drop `pkg/`

Move everything from `pkg/kafka/` to the repo root:

```
config.go consumer.go producer_sync.go producer_async.go sarama.go scramclient.go *_test.go README.md go.mod
```

Import becomes `import "github.com/Roshick/go-autumn-kafka"` (used as
`kafka.CreateSyncProducer...`). Pure `git mv`, no API change in this step.

## 2. Config — remove legacy setup, adopt the slog pattern

**Deleted:**

- `DefaultConfigImpl`, `NewDefaultConfig`, `ConfigItems()`, `ObtainValues(getter)`
- The DEPRECATED section (`ParseTopicConfigs` and its `auconfigenv` usage)
- Deps `StephanHCB/go-autumn-config-api` and `StephanHCB/go-autumn-config-env`

**Added:** `github.com/caarlos0/env/v11` (same as go-autumn-slog).

**New shape:**

```go
type Config struct {
    TopicConfigs map[string]TopicConfig `env:"KAFKA_TOPICS_CONFIG"`
}

func NewConfig() *Config
func (c *Config) ObtainValuesFromEnv() error
```

- `ObtainValuesFromEnv` uses `env.ParseWithOptions` with a `reflect.Type`
  FuncMap parser for `map[string]TopicConfig` (JSON) — same contract as today's
  `KAFKA_TOPICS_CONFIG` JSON blob, so existing service env values keep working.
- `TopicConfig` keeps `PasswordEnvVar` (documented way to avoid inline secrets);
  parsing/validation moves into the config layer with clear errors
  (empty password env var, empty inline password, invalid JSON).
- **`TopicConfig.AuthType` changes from `sarama.SASLMechanism` to a plain
  `string`** (`PLAIN` / `SCRAM-SHA-256` / `SCRAM-SHA-512`, default `PLAIN`) —
  one less sarama type in the public surface.

## 3. Hide sarama — functional options + callbacks

- **`*sarama.Config` presets are gone** from `CreateSyncProducer`,
  `CreateAsyncProducer` and `CreateConsumer`. Replaced by variadic options:

  ```go
  type Option interface{ apply(*sarama.Config) } // unexported internals
  kafka.WithAzureEventHub()          // replaces CreateAzureEventHubConfig()
  kafka.WithCompression(...)         // convenience wrapper for the common knob
  kafka.WithTuning(func(*sarama.Config)) // escape hatch; deliberately ugly
  ```

  The option type itself must not leak `sarama` into godoc signatures — the
  escape hatch is typed as awkwardly as possible (spike: confirm whether
  `WithTuning` can hide `sarama.Config` behind `any` or must leak it).

- **`AsyncProducer.Successes()/Errors()` channels are gone**, replaced by
  options:

  ```go
  kafka.OnDeliverySuccess(func(ctx context.Context, info DeliveryResult)) // our own struct: topic, partition, offset, key — no sarama
  kafka.OnDeliveryError(func(ctx context.Context, err error))
  ```

  One internal goroutine drains both sarama channels; `Close()` stops it and
  flushes.

- **`scramclient.go` becomes fully internal**: `XDGSCRAMClient` struct and
  `newSha256ScramClient` / `newSha512ScramClient` unexported.

Net result: a consuming service no longer needs sarama as a direct require;
renovate bumps it centrally in this repo, making version skew structurally
impossible.

## 4. Public API after v1 (the whole thing)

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

func NewConfig() *Config
func (c *Config) ObtainValuesFromEnv() error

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

Cosmetic fix folded in: unify the `SyncProducer.Close` receiver type param
(`E` -> `V`).

## 5. Execution order (branch `v1-breaking-refactor`, commit by commit)

1. `refactor!: move pkg/kafka to repo root` — pure `git mv`
2. `refactor!: replace go-autumn-config with caarlos0/env` — config.go rework;
   port the 10 existing config tests to the new API
3. `refactor!: functional options, sarama hidden from API` — producers,
   consumer, sarama.go, scramclient.go
4. `refactor!: delivery callbacks instead of channels` — async producer
5. `docs: rewrite README for v1` — README.md is **CRLF**; patch via python
   with `newline=''`; new import paths, config section, async-producer
   section, plus a "Migrating from 0.x" section for the ~20 services
6. Verify: `gofmt -l`, `go build ./...`, `go vet ./...`, `go test ./...`,
   `go mod tidy` and confirm `go-autumn-config-*` is gone from go.mod

## 6. Versioning / release

- Breaking changes as `refactor!:` / `BREAKING CHANGE:` commits — semantic
 -release cuts **v1.0.0** from 0.x. No `/v2` path suffix needed.
- README gets a short migration guide so services can update in one pass:
  import path, config bootstrap, producer construction, async delivery.