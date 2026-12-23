//nolint:testpackage // the tests exercise unexported internals of the kafka package
package kafka

import (
	"context"
	"crypto/tls"
	"testing"
	"time"

	"github.com/IBM/sarama"
)

func TestWithTuning(t *testing.T) {
	t.Parallel()
	config := sarama.NewConfig()
	applyOptions(config, WithTuning(func(c *sarama.Config) {
		c.Producer.RequiredAcks = sarama.WaitForAll
		c.Net.MaxOpenRequests = 7
	}))

	if config.Producer.RequiredAcks != sarama.WaitForAll {
		t.Errorf("expected RequiredAcks = WaitForAll, got %v", config.Producer.RequiredAcks)
	}
	if config.Net.MaxOpenRequests != 7 {
		t.Errorf("expected MaxOpenRequests = 7, got %d", config.Net.MaxOpenRequests)
	}
}

func TestWithAzureEventHub(t *testing.T) {
	t.Parallel()
	const connectionString = "Endpoint=sb://example.servicebus.windows.net/;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessSecret=c3VwZXItc2VjcmV0"

	config := applyOptions(sarama.NewConfig(), WithAzureEventHub(connectionString))

	if !config.Net.TLS.Enable {
		t.Error("expected TLS to be enabled")
	}
	if !config.Net.SASL.Enable {
		t.Error("expected SASL to be enabled")
	}
	if config.Net.SASL.Mechanism != sarama.SASLTypePlaintext {
		t.Errorf("expected SASL mechanism PLAIN, got %q", config.Net.SASL.Mechanism)
	}
	if config.Net.SASL.User != "$ConnectionString" {
		t.Errorf("expected SASL user $ConnectionString, got %q", config.Net.SASL.User)
	}
	if config.Net.SASL.Password != connectionString {
		t.Errorf("expected SASL password to be the connection string, got %q", config.Net.SASL.Password)
	}
	if config.Net.SASL.Version != sarama.SASLHandshakeV0 {
		t.Errorf("expected SASL handshake V0, got %d", config.Net.SASL.Version)
	}
	if config.ApiVersionsRequest {
		t.Error("expected ApiVersionsRequest to be disabled for the V0 SASL handshake")
	}
	if config.Net.KeepAlive != 180*time.Second {
		t.Errorf("expected KeepAlive = 180s, got %v", config.Net.KeepAlive)
	}
	if config.Producer.Compression != sarama.CompressionNone {
		t.Errorf("expected CompressionNone, got %v", config.Producer.Compression)
	}
	if config.Producer.Timeout != 60*time.Second {
		t.Errorf("expected Producer.Timeout = 60s, got %v", config.Producer.Timeout)
	}
	if config.Producer.MaxMessageBytes != 1000000 {
		t.Errorf("expected MaxMessageBytes = 1000000, got %d", config.Producer.MaxMessageBytes)
	}
}

func TestWithTLSEnablesTLSAndClonesConfig(t *testing.T) {
	t.Parallel()
	tlsConfig := &tls.Config{MinVersion: tls.VersionTLS13}
	config := applyOptions(sarama.NewConfig(), WithTLS(tlsConfig))

	if !config.Net.TLS.Enable {
		t.Fatal("expected TLS to be enabled")
	}
	if config.Net.TLS.Config == tlsConfig {
		t.Fatal("expected the supplied TLS config to be cloned")
	}
	if config.Net.TLS.Config.MinVersion != tls.VersionTLS13 {
		t.Errorf("expected TLS minimum version TLS 1.3, got %d", config.Net.TLS.Config.MinVersion)
	}
	if config.Net.SASL.Enable {
		t.Error("enabling TLS must not enable SASL")
	}

	defaultConfig := applyOptions(sarama.NewConfig(), WithTLS(nil))
	if !defaultConfig.Net.TLS.Enable || defaultConfig.Net.TLS.Config == nil {
		t.Error("expected nil TLS config to enable TLS with defaults")
	}
}

func TestWithTLSDoesNotOverrideEventHubSASLHandshake(t *testing.T) {
	t.Parallel()
	const connectionString = "Endpoint=sb://example.servicebus.windows.net/;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessSecret=c3VwZXItc2VjcmV0"
	config := applyOptions(sarama.NewConfig(), WithAzureEventHub(connectionString), WithTLS(nil))

	if !config.Net.TLS.Enable || config.Net.TLS.Config == nil {
		t.Fatal("expected TLS to remain enabled")
	}
	if !config.Net.SASL.Enable || config.Net.SASL.Mechanism != sarama.SASLTypePlaintext {
		t.Error("expected Event Hubs SASL/PLAIN settings to remain enabled")
	}
	if config.Net.SASL.User != azureEventHubSASLUser || config.Net.SASL.Password != connectionString {
		t.Error("expected Event Hubs credentials to remain unchanged")
	}
	if config.Net.SASL.Version != sarama.SASLHandshakeV0 || config.ApiVersionsRequest {
		t.Error("expected the Event Hubs V0 SASL handshake configuration to remain unchanged")
	}
	if err := config.Validate(); err != nil {
		t.Errorf("Event Hubs config with TLS is rejected by Sarama: %v", err)
	}
}

func TestWithCompression(t *testing.T) {
	t.Parallel()
	tests := []struct {
		compression Compression
		expected    sarama.CompressionCodec
	}{
		{CompressionNone, sarama.CompressionNone},
		{CompressionGzip, sarama.CompressionGZIP},
		{CompressionSnappy, sarama.CompressionSnappy},
		{CompressionLZ4, sarama.CompressionLZ4},
		{CompressionZstd, sarama.CompressionZSTD},
		{Compression("unknown-codec"), sarama.CompressionNone},
	}

	for _, test := range tests {
		t.Run(string(test.compression), func(t *testing.T) {
			t.Parallel()
			config := applyOptions(sarama.NewConfig(), WithCompression(test.compression))
			if config.Producer.Compression != test.expected {
				t.Errorf("expected %v, got %v", test.expected, config.Producer.Compression)
			}
		})
	}
}

func TestDeliveryCallbacks(t *testing.T) {
	t.Parallel()
	successCalled := false
	errorCalled := false
	success := func(_ context.Context, _ DeliveryResult) { successCalled = true }
	failure := func(_ context.Context, _ error) { errorCalled = true }

	configurator := &clientConfigurator{config: sarama.NewConfig()}
	for _, opt := range []Option{OnDeliverySuccess(success), OnDeliveryError(failure)} {
		opt.apply(configurator)
	}

	if configurator.deliverySuccess == nil {
		t.Fatal("expected delivery success callback to be set")
	}
	if configurator.deliveryError == nil {
		t.Fatal("expected delivery error callback to be set")
	}

	configurator.deliverySuccess(context.Background(), DeliveryResult{})
	configurator.deliveryError(context.Background(), nil)

	if !successCalled {
		t.Error("expected success callback to have been invoked")
	}
	if !errorCalled {
		t.Error("expected error callback to have been invoked")
	}
}

func TestApplyOptionsSkipsNilAndAppliesInOrder(t *testing.T) {
	t.Parallel()
	config := applyOptions(sarama.NewConfig(),
		nil,
		WithTuning(func(c *sarama.Config) { c.Producer.Timeout = 111 }),
		WithTuning(func(c *sarama.Config) { c.Producer.Timeout = 222 }),
		nil,
	)

	if config.Producer.Timeout != 222 {
		t.Errorf("expected later option to win (Timeout = 222), got %d", config.Producer.Timeout)
	}
}

func TestWithInitialOffset(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		offset   InitialOffset
		expected int64
	}{
		{"oldest", InitialOffsetOldest, sarama.OffsetOldest},
		{"newest", InitialOffsetNewest, sarama.OffsetNewest},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			config := applyOptions(sarama.NewConfig(), WithInitialOffset(test.offset))
			if config.Consumer.Offsets.Initial != test.expected {
				t.Errorf("expected Initial offset %d, got %d", test.expected, config.Consumer.Offsets.Initial)
			}
		})
	}
}

func TestWithInitialOffsetRejectsInvalidValue(t *testing.T) {
	t.Parallel()
	configurator := &clientConfigurator{config: sarama.NewConfig()}
	WithInitialOffset(InitialOffset("smallest")).apply(configurator)

	if !configurator.initialOffsetSet {
		t.Fatal("expected the configured initial offset to be recorded")
	}
	if err := validateInitialOffset(configurator.initialOffset); err == nil {
		t.Fatal("expected an error for an unsupported initial offset")
	}
}

func TestWithTombstones(t *testing.T) {
	t.Parallel()
	configurator := &clientConfigurator{config: sarama.NewConfig()}
	WithTombstones().apply(configurator)
	if !configurator.deliverTombstones {
		t.Fatal("expected tombstone delivery to be enabled")
	}
}
