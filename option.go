package kafka

import (
	"github.com/IBM/sarama"
)

// Option customizes the underlying sarama client configuration. Options are
// applied on top of the settings derived from the topic config (SASL and
// friends), so an option may override them.
//
// Use WithTuning as an escape hatch if you need raw access to sarama.
type Option interface {
	apply(*sarama.Config)
}

type optionFunc func(*sarama.Config)

func (f optionFunc) apply(config *sarama.Config) {
	f(config)
}

// WithTuning is the escape hatch for configuring the underlying sarama
// client directly. It is deliberately typed against sarama: use it only if
// you know what you are doing and accept that sarama becomes a direct
// dependency of your module. Tuning functions are applied in the order the
// options are passed.
func WithTuning(tune func(*sarama.Config)) Option {
	return optionFunc(tune)
}

// WithAzureEventHub applies the settings that Azure Event Hub expects:
// TLS enabled, an aggressive keep-alive (180s) to keep the load balancer
// from dropping idle connections, no compression and a 60s produce timeout
// with a 1MB max message size.
func WithAzureEventHub() Option {
	return optionFunc(func(config *sarama.Config) {
		config.Net.TLS.Enable = true
		config.Net.KeepAlive = 180000

		config.Producer.Compression = sarama.CompressionNone
		config.Producer.Timeout = 60000
		config.Producer.MaxMessageBytes = 1000000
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
	return optionFunc(func(config *sarama.Config) {
		switch compression {
		case CompressionGzip:
			config.Producer.Compression = sarama.CompressionGZIP
		case CompressionSnappy:
			config.Producer.Compression = sarama.CompressionSnappy
		case CompressionLZ4:
			config.Producer.Compression = sarama.CompressionLZ4
		case CompressionZstd:
			config.Producer.Compression = sarama.CompressionZSTD
		default:
			config.Producer.Compression = sarama.CompressionNone
		}
	})
}

func applyOptions(clientConfig *sarama.Config, opts ...Option) *sarama.Config {
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		opt.apply(clientConfig)
	}
	return clientConfig
}
