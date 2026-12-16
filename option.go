package kafka

import (
	"context"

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
// sarama config plus the delivery callbacks of the async producer.
type clientConfigurator struct {
	config *sarama.Config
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
		c.config.Net.TLS.Enable = true
		c.config.Net.KeepAlive = 180000

		c.config.Net.SASL.Enable = true
		c.config.Net.SASL.Mechanism = sarama.SASLTypePlaintext
		c.config.Net.SASL.User = "$ConnectionString"
		c.config.Net.SASL.Password = connectionString
		// Event Hubs implements the V0 SASL handshake only, and sarama
		// requires the ApiVersions request to be disabled whenever the
		// V0 handshake is used.
		c.config.Net.SASL.Version = sarama.SASLHandshakeV0
		c.config.ApiVersionsRequest = false

		c.config.Producer.Compression = sarama.CompressionNone
		c.config.Producer.Timeout = 60000
		c.config.Producer.MaxMessageBytes = 1000000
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
		default:
			c.config.Producer.Compression = sarama.CompressionNone
		}
	})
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
