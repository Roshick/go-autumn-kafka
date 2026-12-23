package kafka

import (
	"context"
	"crypto/tls"
	"fmt"

	"github.com/IBM/sarama"
)

// Option customizes the underlying client (sarama configuration and, for the
// async producer, delivery callbacks). Options are applied on top of the
// settings derived from the topic config (SASL and friends), so an option
// may override them.
//
// Use WithTuning as an escape hatch if you need raw access to sarama.
type Option interface {
	apply(*clientConfigurator)
}

// clientConfigurator is the internal target of an Option: it owns the
// sarama config plus constructor-specific behavior such as consumer offsets,
// tombstone handling, and async producer delivery callbacks.
type clientConfigurator struct {
	config            *sarama.Config
	initialOffset     InitialOffset
	initialOffsetSet  bool
	deliverTombstones bool
	// deliverySuccess and deliveryError may be nil; the async producer
	// then logs delivery outcomes instead of invoking callbacks.
	deliverySuccess func(ctx context.Context, info DeliveryResult)
	deliveryError   func(ctx context.Context, err error)
}

type optionFunc func(*clientConfigurator)

func (f optionFunc) apply(c *clientConfigurator) {
	f(c)
}

// WithTuning is the escape hatch for configuring the underlying sarama
// client directly. It is deliberately typed against sarama: use it only if
// you know what you are doing and accept that sarama becomes a direct
// dependency of your module. Tuning functions are applied in the order the
// options are passed.
func WithTuning(tune func(*sarama.Config)) Option {
	return optionFunc(func(c *clientConfigurator) {
		tune(c.config)
	})
}

// WithTLS enables TLS for the Kafka connection. A nil config uses the TLS
// defaults. Clone the provided config so Sarama cannot mutate caller-owned
// configuration.
func WithTLS(config *tls.Config) Option {
	return optionFunc(func(c *clientConfigurator) {
		c.config.Net.TLS.Enable = true
		if config == nil {
			c.config.Net.TLS.Config = &tls.Config{}
			return
		}
		c.config.Net.TLS.Config = config.Clone()
	})
}

// WithAzureEventHub applies the settings that Azure Event Hub expects:
// TLS enabled with SASL/PLAIN authentication, an aggressive keep-alive
// (180s) to keep the load balancer from dropping idle connections, no
// compression and a 60s produce timeout with a 1MB max message size.
//
// connectionString is the "ConnectionString" value of the namespace or
// hub from the Azure portal (or equivalent). It is used as the SASL
// password together with the fixed "$ConnectionString" username that
// Event Hubs requires.
func WithAzureEventHub(connectionString string) Option {
	return optionFunc(func(c *clientConfigurator) {
		applyAzureEventHubConfig(c.config, connectionString)
	})
}

// Compression selects the compression codec used by producers.
// It exists so that WithCompression does not leak sarama's
// CompressionCodec into the public API.
type Compression string

const (
	// CompressionNone disables compression (the sarama default).
	CompressionNone Compression = "none"
	// CompressionGzip uses gzip compression.
	CompressionGzip Compression = "gzip"
	// CompressionSnappy uses snappy compression.
	CompressionSnappy Compression = "snappy"
	// CompressionLZ4 uses lz4 compression.
	CompressionLZ4 Compression = "lz4"
	// CompressionZstd uses zstd compression.
	CompressionZstd Compression = "zstd"
)

// WithCompression sets the producer compression codec.
func WithCompression(compression Compression) Option {
	return optionFunc(func(c *clientConfigurator) {
		switch compression {
		case CompressionGzip:
			c.config.Producer.Compression = sarama.CompressionGZIP
		case CompressionSnappy:
			c.config.Producer.Compression = sarama.CompressionSnappy
		case CompressionLZ4:
			c.config.Producer.Compression = sarama.CompressionLZ4
		case CompressionZstd:
			c.config.Producer.Compression = sarama.CompressionZSTD
		case CompressionNone:
			c.config.Producer.Compression = sarama.CompressionNone
		default:
			c.config.Producer.Compression = sarama.CompressionNone
		}
	})
}

// InitialOffset selects where a consumer starts consuming a partition for
// which Kafka has no committed offset.
// It exists so that WithInitialOffset does not leak sarama's
// OffsetOldest/OffsetNewest sentinels into the public API.
type InitialOffset string

const (
	// InitialOffsetOldest starts from the oldest offset currently stored
	// on the broker (replays the topic's retained messages).
	InitialOffsetOldest InitialOffset = "oldest"
	// InitialOffsetNewest starts from the newest offset (messages produced
	// before a partition with no committed offset joins or rejoins may be
	// skipped). This is the sarama default.
	InitialOffsetNewest InitialOffset = "newest"
)

// WithInitialOffset sets the offset a consumer uses whenever Kafka has no
// committed offset for a partition, including on first assignment or after
// offsets expire. It does not affect partitions with committed offsets.
func WithInitialOffset(offset InitialOffset) Option {
	return optionFunc(func(c *clientConfigurator) {
		c.initialOffset = offset
		c.initialOffsetSet = true
		c.config.Consumer.Offsets.Initial = initialOffsetToSarama(offset)
	})
}

// WithTombstones makes a consumer invoke its receive callback for Kafka
// tombstones, passing the record key and a nil event. Callback errors retry
// the tombstone in order like other messages. By default, tombstones are
// marked as processed without invoking the callback.
func WithTombstones() Option {
	return optionFunc(func(c *clientConfigurator) {
		c.deliverTombstones = true
	})
}

func validateInitialOffset(offset InitialOffset) error {
	switch offset {
	case InitialOffsetOldest, InitialOffsetNewest:
		return nil
	default:
		return fmt.Errorf(
			"unsupported initial offset %q, expected %q or %q",
			offset,
			InitialOffsetOldest,
			InitialOffsetNewest,
		)
	}
}

func initialOffsetToSarama(offset InitialOffset) int64 {
	if offset == InitialOffsetOldest {
		return sarama.OffsetOldest
	}
	return sarama.OffsetNewest
}

// OnDeliverySuccess registers a callback that is invoked for every message
// the async producer has successfully delivered (broker ack received).
// It runs on an internal goroutine. Without this option, successful
// deliveries are logged at debug level.
func OnDeliverySuccess(callback func(ctx context.Context, info DeliveryResult)) Option {
	return optionFunc(func(c *clientConfigurator) {
		c.deliverySuccess = callback
	})
}

// OnDeliveryError registers a callback that is invoked for every message
// the async producer failed to deliver. It runs on the same internal
// goroutine as the success callback. Without this option, delivery errors
// are logged at error level.
func OnDeliveryError(callback func(ctx context.Context, err error)) Option {
	return optionFunc(func(c *clientConfigurator) {
		c.deliveryError = callback
	})
}

// applyOptions applies opts to an already-created sarama config and returns
// it. Used by the sync producer and the consumer, which have no delivery
// callbacks.
func applyOptions(clientConfig *sarama.Config, opts ...Option) *sarama.Config {
	c := &clientConfigurator{config: clientConfig}
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		opt.apply(c)
	}
	return c.config
}
