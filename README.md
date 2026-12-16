# go-autumn-kafka

Inspired by the go-autumn framework, go-autumn-kafka offers a lightweight Kafka wrapper for type-safe producers and consumers, ensuring a more secure and predictable messaging system.

## Features

- **Type Safe**: Ensures type safety for both producers and consumers.
- **ConfigLoader Compatibility**: Provides config compatible with [go-autumn-configloader](https://github.com/Roshick/go-autumn-configloader).
- **Context Aware**: Producer calls respect context cancellation and deadlines.
- **Optional Authentication**: SASL is only enabled when credentials are configured, so local clusters without auth just work.
- **Sync and Async Producers**: Choose between broker-acked writes and fire-and-forget with observable delivery channels.

## Table of Contents

- [Features](#features)
- [Installation](#installation)
- [Usage](#usage)
  - [Producer](#producer)
  - [Async Producer](#async-producer)
  - [Consumer](#consumer)
- [Configuration](#configuration)
- [Authentication](#authentication)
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

	"github.com/Roshick/go-autumn-kafka/pkg/kafka"
)

type Message struct {
	Example string
}

func main() {
	config := kafka.TopicConfig{
		Topic:    "some-topic",
		Username: "some-username",
		Password: "some-password",
		Brokers:  []string{"localhost:9092"},
	}

	producer, err := kafka.CreateSyncProducer[Message](context.TODO(), config, nil)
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

The sync producer blocks until the broker acknowledges the write (or the context is done). If you prefer higher throughput with fire-and-forget semantics, use the async producer:

### Async Producer

```go
package main

import (
	"context"
	"fmt"

	"github.com/Roshick/go-autumn-kafka/pkg/kafka"
)

type Message struct {
	Example string
}

func main() {
	config := kafka.TopicConfig{
		Topic:   "some-topic",
		Brokers: []string{"localhost:9092"},
	}

	producer, err := kafka.CreateAsyncProducer[Message](context.TODO(), config, nil)
	if err != nil {
		panic("failed to instantiate kafka async producer: " + err.Error())
	}
	defer producer.Close(context.TODO())

	// Observe delivery outcomes; both channels must be consumed,
	// otherwise the producer may block once their buffers fill up.
	go func() {
		for success := range producer.Successes() {
			fmt.Printf("delivered to %s at offset %d\n", success.Topic, success.Offset)
		}
	}()
	go func() {
		for err := range producer.Errors() {
			fmt.Printf("delivery failed: %v\n", err)
		}
	}()

	// Returns as soon as the message is handed to the producer, not when
	// the broker has acknowledged it.
	err = producer.Produce(context.TODO(), nil, &Message{
		Example: "Hello World",
	})
	if err != nil {
		panic("failed to enqueue message: " + err.Error())
	}
}
```

### Consumer

Here’s an example of a type-safe Kafka consumer:

```go
package main

import (
	"context"
	"fmt"
	"time"

	"github.com/Roshick/go-autumn-kafka/pkg/kafka"
)

type Message struct {
  Example string
}

func main() {
  config := kafka.TopicConfig{
    Topic:         "some-topic",
    Username:      "some-username",
    Password:      "some-password",
    ConsumerGroup: ptr("some-consumer-group"),
    Brokers:       []string{"localhost:9092"},
  }

  callback := func(ctx context.Context, key *string, msg *Message, timestamp time.Time) error {
    if msg != nil {
      fmt.Printf("Message %v received at timestamp %v\n", *msg, timestamp)
    }
    return nil
  }

  // Create consumer and start receive loop asynchronously
  consumer, err := kafka.CreateConsumer[Message](context.TODO(), config, callback, nil)
  if err != nil {
    panic("failed to instantiate kafka consumer: " + err.Error())
  }
  defer consumer.Close(context.TODO())

  // Keep process alive
  time.Sleep(60 * time.Second)
}

func ptr[E any](e E) *E {
  return &e
}
```

## Configuration

Use the [go-autumn-configloader](https://github.com/Roshick/go-autumn-configloader) to manage and load your Kafka configuration settings. Here's an example configuration file (`config.yaml`):

```yaml
KAFKA_TOPICS_CONFIG: |
  {
    "some-topic-config": {
      "topic": "some-topic",
      "brokers": [
        "localhost:9092"
      ],
      "username": "some-username",
      "password": "some-password"
    }
  }
```

To load and access this configuration, use the `configloader` in your application:

```go
package main

import (
	"context"
	
	"github.com/Roshick/go-autumn-configloader/pkg/configloader"
	"github.com/Roshick/go-autumn-kafka/pkg/kafka"
)

type Message struct {
	Example string
}

func main() {
	config := kafka.NewDefaultConfig()
	yamlProvider := configloader.CreateYAMLConfigFileProvider("config.yaml")

	configLoader := configloader.New()
	if err := configLoader.LoadConfig(config, yamlProvider); err != nil {
		panic("failed to load config values: " + err.Error())
	}

	topicConfig, ok := config.TopicConfigs("some-topic-config")
	if !ok {
		panic("failed to find topic config for some-topic-config")
	}
	producer, err := kafka.CreateSyncProducer[Message](context.TODO(), topicConfig, nil)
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

When credentials are configured, the following mechanisms are supported via `authType`:

| `authType`         | Description                        |
|--------------------|------------------------------------|
| `PLAIN` (default)  | Plain username/password (e.g. TLS-enabled clusters without SCRAM) |
| `SCRAM-SHA-256`    | SCRAM with SHA-256                 |
| `SCRAM-SHA-512`    | SCRAM with SHA-512                 |

The password can be provided directly or via an environment variable reference (`passwordEnvVar`), which is resolved at config load time:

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

## Contributing

Contributions are welcome! Please fork the repository and submit a pull request, or open an issue to report bugs or request new features.

## License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.
