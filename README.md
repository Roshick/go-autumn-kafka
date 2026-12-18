# go-autumn-kafka

Inspired by the go-autumn framework, go-autumn-kafka offers a lightweight Kafka wrapper for type-safe producers and consumers, ensuring a more secure and predictable messaging system.

## Features

- **Type Safe**: Events are typed Go structs; marshalling/unmarshalling is handled for you.
- **Sarama Free API**: The public surface is pure Go — sarama types never leak except through the explicit `WithTuning` escape hatch.
- **Context Aware**: Producer sends and shutdown respect context cancellation and deadlines.
- **Optional Authentication**: SASL is only enabled when credentials are configured, so local clusters without auth just work.
- **Sync and Async Producers**: Choose between broker-acked writes and fire-and-forget with delivery callbacks.
- **Env Based Configuration**: Topic configs are loaded from a single JSON-valued environment variable.

## Table of Contents

- [Features](#features)
- [Installation](#installation)
- [Usage](#usage)
  - [Producer](#producer)
  - [Async Producer](#async-producer)
  - [Consumer](#consumer)
  - [Options](#options)
- [Configuration](#configuration)
- [Authentication](#authentication)
- [Future improvements](#future-improvements)
- [Migrating from 0.x](#migrating-from-0x)
- [Contributing](#contributing)
- [License](#license)

## Installation

Install go-autumn-kafka with the following command:

```sh
go get github.com/Roshick/go-autumn-kafka
```

## Usage

### Producer

Creating a type-safe Kafka producer is straightforward:

```go
package main

import (
	"context"

	"github.com/Roshick/go-autumn-kafka"
)

type Message struct {
	Example string
}

func main() {
	topicConfig := kafka.TopicConfig{
		Topic:    "some-topic",
		Username: "some-username",
		Password: "some-password",
		Brokers:  []string{"localhost:9092"},
	}

	producer, err := kafka.CreateSyncProducer[Message](context.TODO(), topicConfig)
	if err != nil {
		panic("failed to instantiate kafka producer: " + err.Error())
	}
	defer producer.Close(context.TODO())

	err = producer.Produce(context.TODO(), nil, &Message{
		Example: "Hello World",
	})
	if err != nil {
		panic("failed to produce message: " + err.Error())
	}
}
```

The sync producer blocks until the broker acknowledges the write (or the context is done). If a context is canceled after Sarama submitted a message, the send returns an error matching `kafka.ErrDeliveryOutcomeUnknown`; the message may still be delivered, so do not blindly retry it. A context canceled before submission returns its context error without sending. If you prefer higher throughput with fire-and-forget semantics, use the async producer:

### Async Producer

The async producer hands messages to an internal queue and returns immediately. Delivery outcomes are reported through callbacks:

```go
package main

import (
	"context"
	"fmt"

	"github.com/Roshick/go-autumn-kafka"
)

type Message struct {
	Example string
}

func main() {
	topicConfig := kafka.TopicConfig{
		Topic:   "some-topic",
		Brokers: []string{"localhost:9092"},
	}

	producer, err := kafka.CreateAsyncProducer[Message](context.TODO(), topicConfig,
		kafka.OnDeliverySuccess(func(ctx context.Context, info kafka.DeliveryResult) {
			fmt.Printf("delivered to %s at offset %d\n", info.Topic, info.Offset)
		}),
		kafka.OnDeliveryError(func(ctx context.Context, err error) {
			fmt.Printf("delivery failed: %v\n", err)
		}),
	)
	if err != nil {
		panic("failed to instantiate kafka async producer: " + err.Error())
	}
	// Close() flushes pending messages and waits for delivery outcomes
	// until its context is canceled.
	defer producer.Close(context.TODO())

	// Returns as soon as the message is enqueued, not when the broker
	// has acknowledged it.
	err = producer.Produce(context.TODO(), nil, &Message{
		Example: "Hello World",
	})
	if err != nil {
		panic("failed to enqueue message: " + err.Error())
	}
}
```

Delivery callbacks run serially on one internal goroutine and should return promptly. If a callback blocks, Sarama's result and input queues can fill, causing later `Produce(ctx)` calls to wait for queue space or return when their context is canceled. A canceled enqueue does not undo messages already accepted by Sarama. Without callbacks, successful deliveries are logged at debug level and failures at error level. `Close(ctx)` flushes and drains delivery results while the context remains active; if it expires, shutdown continues in the background, but a blocked callback can prevent shutdown from completing until it returns. From a delivery callback, call `Close` with the callback's `ctx` to initiate shutdown without waiting on the callback itself.

### Consumer

Here's an example of a type-safe Kafka consumer:

```go
package main

import (
	"context"
	"fmt"
	"time"

	"github.com/Roshick/go-autumn-kafka"
)

type Message struct {
	Example string
}

func main() {
	consumerGroup := "some-consumer-group"
	topicConfig := kafka.TopicConfig{
		Topic:         "some-topic",
		Username:      "some-username",
		Password:      "some-password",
		ConsumerGroup: &consumerGroup,
		Brokers:       []string{"localhost:9092"},
	}

	callback := func(ctx context.Context, key *string, event *Message, timestamp time.Time) error {
		fmt.Printf("Message %v received at timestamp %v\n", *event, timestamp)
		return nil
	}

	consumer, err := kafka.CreateConsumer[Message](context.TODO(), topicConfig, callback)
	if err != nil {
		panic("failed to instantiate kafka consumer: " + err.Error())
	}
	defer consumer.Close(context.TODO())

	// Keep process alive
	time.Sleep(60 * time.Second)
}
```

The callback runs on an internal goroutine. Returning an error causes that same message to be retried, in partition order, with a backoff that starts at 100 ms and doubles up to 5 seconds; later messages in the partition are not processed until the callback succeeds or the consumer session is canceled. Only the first callback failure is logged. On cancellation, the failed message remains unmarked and Kafka can redeliver it in a later session. Messages that fail to unmarshal into the event type are logged, skipped, and marked as processed so a single malformed message cannot block the partition forever. This intentionally discards malformed records; route such records to a dead-letter topic before marking them if they must be retained.

Kafka tombstones (records with a null value, commonly used to delete keys from compacted topics) are marked as processed by default and do not invoke the callback. Use `kafka.WithTombstones()` to receive them through the same callback with the record key and a `nil` event; callback errors retry the tombstone in partition order before the offset is marked. A non-null Kafka value containing JSON `null` is not a tombstone and continues through the normal JSON decoding path.

Poll `consumer.StalledPartitions(minDuration)` to get a snapshot of topic/partition pairs whose current callback has been failing for at least the supplied duration. Each entry includes the time of its first callback failure, but never includes the message key or payload; applications can export the snapshot as metrics or use it for alerting. A partition disappears when its callback succeeds or its claim ends. In particular, a rebalance can revoke a stalled claim before recovery, clearing the local signal even though the failed message was not marked; whether Kafka redelivers it depends on committed offsets and the configured initial-offset behavior below.

`Stop()` requests shutdown without waiting and is safe to call from a receive callback. Do not call `Close(ctx)` or `Wait(ctx)` from a callback: both wait for the callback's consume loop to unwind. Call `Close(ctx)` from the owning goroutine to stop and wait; if its context expires, shutdown continues in the background, and `Wait(ctx)` can be used later to observe completion and terminal errors. Transient consume errors continue to be retried, and callbacks should return when their context is canceled so shutdown can complete promptly. A callback panic is recovered, stops the consumer, and is reported by `Wait`; the panicking message remains unmarked for possible redelivery.

To run the Kafka integration tests locally, start a single-node Kafka broker with Podman (replace `podman` with `docker` if preferred):

```sh
podman run --detach --rm --name go-autumn-kafka-test -p 9092:9092 \
  -e CLUSTER_ID=MkU3OEVBNTcwNTJENDM2Qk \
  -e KAFKA_NODE_ID=1 \
  -e KAFKA_PROCESS_ROLES=broker,controller \
  -e KAFKA_LISTENERS=PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093 \
  -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:9092 \
  -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
  -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
  -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 \
  -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
  -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
  -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
  -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 \
  docker.io/apache/kafka:3.9.1

KAFKA_BROKERS=localhost:9092 go test -count=1 -timeout 120s -run '^TestConsumer(GroupRebalanceReplayAndResume|CommitsTrailingTombstoneOnCompactedTopic)$' .
podman stop go-autumn-kafka-test
```

The integration tests create temporary topics and consumer groups. They verify replay after a rebalance and resume from a committed offset, and verify that a trailing tombstone on a compacted topic advances the committed offset. They run against Kafka in CI and are skipped by default when `KAFKA_BROKERS` is unset.

Whenever Kafka has no committed offset for a partition, the consumer starts at the newest offset by default. This also applies after a session ends before any offset for that partition has been committed; in that case, `newest` can skip uncommitted records, including a callback-failed message. Pass `kafka.WithInitialOffset(kafka.InitialOffsetOldest)` to replay retained messages instead (or set `"initialOffset": "oldest"` in the topic config); this can also replay earlier records.

### Options

All three constructors accept functional options:

| Option | Description |
|--------|-------------|
| `kafka.WithAzureEventHub(connectionString)` | TLS on, SASL/PLAIN auth with the connection string, aggressive keep-alive, no compression, 60s produce timeout, 1MB max message size — the preset Azure Event Hub expects. |
| `kafka.WithTLS(config)` | Enables TLS using the supplied `*tls.Config`; pass `nil` to use system TLS defaults. Credentials do not enable TLS automatically, so use this for authenticated non-Event-Hubs clusters that require encryption. |
| `kafka.WithCompression(kafka.CompressionGzip)` | Set the producer compression codec (`none`, `gzip`, `snappy`, `lz4`, `zstd`). |
| `kafka.WithInitialOffset(kafka.InitialOffsetOldest)` | Consumer only: where a partition starts whenever it has no committed offset (`oldest` replays retained messages; `newest` — the default — may skip records accumulated before the consumer joins or rejoins). Committed offsets take precedence. |
| `kafka.WithTombstones()` | Consumer only: deliver Kafka tombstones to the callback with the record key and a `nil` event; by default tombstones are marked without invoking the callback. |
| `kafka.OnDeliverySuccess(func(ctx, kafka.DeliveryResult))` | Async producer only: invoked for every broker-acked message. |
| `kafka.OnDeliveryError(func(ctx, error))` | Async producer only: invoked for every failed delivery. |
| `kafka.WithTuning(func(*sarama.Config))` | Escape hatch for raw sarama configuration. Use only if you accept sarama as a direct dependency of your module. |

Options are applied on top of the settings derived from the topic config (SASL and friends), so an option may override them.

For example, pass `kafka.WithTLS(nil)` to `CreateSyncProducer`, `CreateAsyncProducer`, or `CreateConsumer` to enable TLS with system certificate roots. Azure Event Hubs already enables TLS through its preset; adding `WithTLS` is optional and does not change its required SASL V0 handshake.

## Configuration

Topic configs are read from the `KAFKA_TOPICS_CONFIG` environment variable as a JSON object mapping arbitrary config keys to topic definitions:

```yaml
KAFKA_TOPICS_CONFIG: |
  {
    "some-topic-config": {
      "topic": "some-topic",
      "brokers": [
        "localhost:9092"
      ],
      "username": "some-username",
      "passwordEnvVar": "KAFKA_PASSWORD"
    }
  }
```

Consumer groups additionally support an `initialOffset` field — either `newest` (default) or `oldest` (case-insensitive):

```yaml
KAFKA_TOPICS_CONFIG: |
  {
    "some-topic-config": {
      "topic": "some-topic",
      "brokers": [
        "localhost:9092"
      ],
      "consumerGroup": "some-consumer-group",
      "initialOffset": "oldest"
    }
  }
```

It controls where a partition starts whenever Kafka has no committed offset for it: `oldest` replays the topic's retained messages, while `newest` starts at the current end and may skip records accumulated before the consumer joins or rejoins. This can happen when a session ends before an offset is committed. Partitions with committed offsets resume from those offsets regardless of this setting. It can also be set per-consumer with the `kafka.WithInitialOffset` option, which overrides the value from the environment.

In your application, create a `kafka.Config`, parse it from the environment and look up topic configs by key:

```go
package main

import (
	"context"

	"github.com/Roshick/go-autumn-kafka"
)

type Message struct {
	Example string
}

func main() {
	config := kafka.NewConfig()
	if err := config.ObtainValuesFromEnv(); err != nil {
		panic("failed to load kafka config: " + err.Error())
	}

	topicConfig, ok := config.TopicConfig("some-topic-config")
	if !ok {
		panic("failed to find topic config for some-topic-config")
	}

	producer, err := kafka.CreateSyncProducer[Message](context.TODO(), topicConfig)
	if err != nil {
		panic("failed to instantiate kafka producer: " + err.Error())
	}

	err = producer.Produce(context.TODO(), nil, &Message{
		Example: "Hello World",
	})
	if err != nil {
		panic("failed to produce message: " + err.Error())
	}
}
```

## Authentication

Authentication is optional. If no `username` and no password are configured, SASL is disabled entirely and the producer/consumer talks to the cluster in plaintext — which is the right setup for local development clusters (e.g. a plain Docker Compose Kafka).

When credentials are configured, the following mechanisms are supported via `authType`. SASL credentials alone do not enable TLS; without `kafka.WithTLS(...)`, the connection remains plaintext, which can expose credentials and message data. Enable TLS for brokers that support it (Event Hubs does so automatically):

| `authType`         | Description                        |
|--------------------|------------------------------------|
| `PLAIN` (default)  | Plain username/password (e.g. TLS-enabled clusters without SCRAM) |
| `SCRAM-SHA-256`    | SCRAM with SHA-256                 |
| `SCRAM-SHA-512`    | SCRAM with SHA-512                 |

The password can be provided directly (`password`) or via an environment variable reference (`passwordEnvVar`), which is resolved at config load time. `passwordEnvVar` wins if both are set:

```yaml
KAFKA_TOPICS_CONFIG: |
  {
    "some-topic-config": {
      "topic": "some-topic",
      "brokers": [
        "kafka.example.com:9093"
      ],
      "username": "some-username",
      "passwordEnvVar": "KAFKA_PASSWORD",
      "authType": "SCRAM-SHA-512"
    }
  }
```

### Azure Event Hubs

Broker addresses containing `.servicebus.windows.net` are auto-detected as Azure Event Hubs and get the exact client configuration the namespace expects: TLS, SASL/PLAIN with the fixed `$ConnectionString` username and your connection string as the password (using the V0 SASL handshake Event Hubs implements), an aggressive keep-alive to survive the load balancer's idle timeout, no compression, a 60s produce timeout and a 1MB max message size.

The connection string is provided like any other password — via `password` or `passwordEnvVar` — and no `username` is needed:

```yaml
KAFKA_TOPICS_CONFIG: |
  {
    "events": {
      "topic": "events",
      "brokers": [
        "my-namespace.servicebus.windows.net:9093"
      ],
      "passwordEnvVar": "EVENT_HUBS_CONNECTION_STRING",
      "authType": "PLAIN"
    }
  }
```

For programmatic use, the same preset is available as the [`WithAzureEventHub(connectionString)`](#options) option. When the broker address is auto-detected as Event Hubs, you can omit `password` and `passwordEnvVar` and pass the connection string through this option to any constructor.

The live smoke test `TestAzureEventHubsProduceConsume` uses the real library consumer and both producer constructors to verify synchronous produce/readback, asynchronous delivery acknowledgement, and asynchronous readback. It is skipped unless all of these are set: `EVENT_HUBS_BROKER` (for example `my-namespace.servicebus.windows.net:9093`), `EVENT_HUBS_TOPIC` (a dedicated test hub), `EVENT_HUBS_CONSUMER_GROUP`, and `EVENT_HUBS_CONNECTION_STRING`. Use a dedicated consumer group with no previously committed offsets (create a fresh one or reset it before running); the test uses `oldest` so it can start before assignment and filters its uniquely identified test records.

```sh
EVENT_HUBS_BROKER='my-namespace.servicebus.windows.net:9093' \
EVENT_HUBS_TOPIC='go-autumn-kafka-test' \
EVENT_HUBS_CONSUMER_GROUP='go-autumn-kafka-smoke' \
EVENT_HUBS_CONNECTION_STRING="$EVENT_HUBS_CONNECTION_STRING" \
go test -count=1 -timeout 180s -run '^TestAzureEventHubsProduceConsume$' .
```

The command requires the environment variable `EVENT_HUBS_CONNECTION_STRING` to already contain the secret; do not commit or paste the connection string into source control. The live test is not run in CI because it requires a real Azure namespace and credentials.

## Migrating from 0.x

v1.0.0 is a breaking release. Changes from 0.x:

- **Import path**: the package moved out of `pkg/`. Import `github.com/Roshick/go-autumn-kafka` instead of `github.com/Roshick/go-autumn-kafka/pkg/kafka`.
- **Configuration**: the go-autumn-config based setup is gone. Use `kafka.NewConfig()` + `config.ObtainValuesFromEnv()` and `config.TopicConfig(key)` (the field is `Topics`, the accessor is `TopicConfig`).
- **Client tuning**: constructors no longer take a `*sarama.Config` preset. Pass options instead: `kafka.WithAzureEventHub(connectionString)` replaces `kafka.CreateAzureEventHubConfig()`, `kafka.WithCompression(...)` sets the codec, and `kafka.WithTuning(func(*sarama.Config))` is the raw escape hatch.
- **Async deliveries**: `Successes()` and `Errors()` channels are gone. Register `kafka.OnDeliverySuccess` / `kafka.OnDeliveryError` callbacks instead; `Close(ctx)` waits for delivery outcomes until the context is canceled, after which shutdown continues in the background.
- **Consumer callbacks**: the callback type is now the named `kafka.ReceiveCallback[E]`. Returning an error retries that message in partition order until success or session cancellation; messages that fail to unmarshal are skipped and marked instead of delivered as zero-value events.

## Future improvements

- **Dead-lettering:** provide an opt-in policy for malformed records and permanently failing callbacks, marking the source offset only after the dead-letter write succeeds.
- **Async callback dispatch:** consider decoupling delivery callbacks from Sarama's result-draining goroutine only with a defined bounded-queue and backpressure contract; callbacks currently run serially and should return promptly.

## Contributing

Contributions are welcome! Please fork the repository and submit a pull request, or open an issue to report bugs or request new features.

## License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.