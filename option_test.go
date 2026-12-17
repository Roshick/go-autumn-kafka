package kafka

import (
	"context"
	"testing"

	"github.com/IBM/sarama"
)

func TestWithTuning(t *testing.T) {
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
	if config.Net.KeepAlive != 180000 {
		t.Errorf("expected KeepAlive = 180000, got %d", config.Net.KeepAlive)
	}
	if config.Producer.Compression != sarama.CompressionNone {
		t.Errorf("expected CompressionNone, got %v", config.Producer.Compression)
	}
	if config.Producer.Timeout != 60000 {
		t.Errorf("expected Producer.Timeout = 60000, got %d", config.Producer.Timeout)
	}
	if config.Producer.MaxMessageBytes != 1000000 {
		t.Errorf("expected MaxMessageBytes = 1000000, got %d", config.Producer.MaxMessageBytes)
	}
}

func TestWithCompression(t *testing.T) {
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
			config := applyOptions(sarama.NewConfig(), WithCompression(test.compression))
			if config.Producer.Compression != test.expected {
				t.Errorf("expected %v, got %v", test.expected, config.Producer.Compression)
			}
		})
	}
}

func TestDeliveryCallbacks(t *testing.T) {
	successCalled := false
	errorCalled := false
	success := func(ctx context.Context, info DeliveryResult) { successCalled = true }
	failure := func(ctx context.Context, err error) { errorCalled = true }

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
	tests := []struct {
		name     string
		offset   InitialOffset
		expected int64
	}{
		{"oldest", InitialOffsetOldest, sarama.OffsetOldest},
		{"newest", InitialOffsetNewest, sarama.OffsetNewest},
		{"unknown falls back to newest", InitialOffset("smallest"), sarama.OffsetNewest},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			config := applyOptions(sarama.NewConfig(), WithInitialOffset(test.offset))
			if config.Consumer.Offsets.Initial != test.expected {
				t.Errorf("expected Initial offset %d, got %d", test.expected, config.Consumer.Offsets.Initial)
			}
		})
	}
}
