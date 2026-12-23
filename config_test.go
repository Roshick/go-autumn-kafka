//nolint:testpackage // the tests exercise unexported internals of the kafka package
package kafka

import (
	"testing"
	"time"

	"github.com/IBM/sarama"
)

func TestParseTopicConfigs_NoCredentials(t *testing.T) {
	t.Parallel()
	configs, err := parseTopicConfigs(`{
		"orders": {"topic": "orders", "brokers": ["localhost:9092"]}
	}`)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	config, ok := configs["orders"]
	if !ok {
		t.Fatal("expected topic key 'orders'")
	}
	if config.Username != "" || config.Password != "" {
		t.Errorf("expected no credentials, got %q/%q", config.Username, config.Password)
	}
	if config.Topic != "orders" {
		t.Errorf("unexpected topic %q", config.Topic)
	}
	if len(config.Brokers) != 1 || config.Brokers[0] != "localhost:9092" {
		t.Errorf("unexpected brokers %v", config.Brokers)
	}
	if config.AuthType != AuthTypePlain {
		t.Errorf("expected auth type %q, got %q", AuthTypePlain, config.AuthType)
	}
}

func TestParseTopicConfigs_PasswordFromEnvVar(t *testing.T) {
	t.Setenv("KAFKA_ORDERS_PASSWORD", "secret")
	configs, err := parseTopicConfigs(`{
		"orders": {
			"topic": "orders",
			"brokers": ["localhost:9092"],
			"username": "user",
			"passwordEnvVar": "KAFKA_ORDERS_PASSWORD"
		}
	}`)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	config := configs["orders"]
	if config.Password != "secret" {
		t.Errorf("expected password 'secret', got %q", config.Password)
	}
	if config.Username != "user" {
		t.Errorf("expected username 'user', got %q", config.Username)
	}
}

// Regression test: the inline password branch used to dereference a nil
// PasswordEnvVar and panic. The inline value is used as the literal
// secret (v1 semantics; use passwordEnvVar for secrets).
func TestParseTopicConfigs_InlinePassword_DoesNotPanic(t *testing.T) {
	t.Parallel()
	configs, err := parseTopicConfigs(`{
		"orders": {
			"topic": "orders",
			"brokers": ["localhost:9092"],
			"username": "user",
			"password": "inline-secret"
		}
	}`)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	config := configs["orders"]
	if config.Password != "inline-secret" {
		t.Errorf("expected password 'inline-secret', got %q", config.Password)
	}
}

// passwordEnvVar takes precedence over an inline password.
func TestParseTopicConfigs_PasswordEnvVarTakesPrecedence(t *testing.T) {
	t.Setenv("KAFKA_ORDERS_PASSWORD", "env-secret")
	configs, err := parseTopicConfigs(`{
		"orders": {
			"topic": "orders",
			"brokers": ["localhost:9092"],
			"username": "user",
			"password": "inline-secret",
			"passwordEnvVar": "KAFKA_ORDERS_PASSWORD"
		}
	}`)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if configs["orders"].Password != "env-secret" {
		t.Errorf("expected password 'env-secret', got %q", configs["orders"].Password)
	}
}

func TestParseTopicConfigs_EmptyPasswordEnvVarErrors(t *testing.T) {
	t.Parallel()
	_, err := parseTopicConfigs(`{
		"orders": {
			"topic": "orders",
			"brokers": ["localhost:9092"],
			"username": "user",
			"passwordEnvVar": "KAFKA_ORDERS_PASSWORD_DEFINITELY_MISSING"
		}
	}`)
	if err == nil {
		t.Fatal("expected error for empty password env var, got nil")
	}
}

func TestParseTopicConfigs_EmptyInlinePasswordErrors(t *testing.T) {
	t.Parallel()
	_, err := parseTopicConfigs(`{
		"orders": {
			"topic": "orders",
			"brokers": ["localhost:9092"],
			"username": "user",
			"password": ""
		}
	}`)
	if err == nil {
		t.Fatal("expected error for empty inline password, got nil")
	}
}

func TestParseTopicConfigs_InvalidAuthTypeErrors(t *testing.T) {
	t.Parallel()
	_, err := parseTopicConfigs(`{
		"orders": {"topic": "orders", "brokers": ["localhost:9092"], "authType": "KERBEROS"}
	}`)
	if err == nil {
		t.Fatal("expected error for unsupported authType, got nil")
	}
}

func TestParseTopicConfigs_AuthTypeIsNormalized(t *testing.T) {
	t.Parallel()
	configs, err := parseTopicConfigs(`{
		"orders": {"topic": "orders", "brokers": ["localhost:9092"], "authType": " scram-sha-256 "}
	}`)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if configs["orders"].AuthType != AuthTypeScramSha256 {
		t.Errorf("expected %q, got %q", AuthTypeScramSha256, configs["orders"].AuthType)
	}
}

func TestParseTopicConfigs_InvalidJSON(t *testing.T) {
	t.Parallel()
	if _, err := parseTopicConfigs(`{oops`); err == nil {
		t.Fatal("expected error for invalid json, got nil")
	}
}

func TestBuildClientConfig_NoCredentials_DisablesSASL(t *testing.T) {
	t.Parallel()
	clientConfig, err := buildClientConfig(TopicConfig{
		Topic:   "orders",
		Brokers: []string{"localhost:9092"},
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if clientConfig.Net.SASL.Enable {
		t.Error("expected SASL to be disabled without credentials")
	}
}

func TestBuildClientConfig_DefaultsToPlain(t *testing.T) {
	t.Parallel()
	clientConfig, err := buildClientConfig(TopicConfig{
		Topic:    "orders",
		Brokers:  []string{"localhost:9092"},
		Username: "user",
		Password: "secret",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !clientConfig.Net.SASL.Enable {
		t.Error("expected SASL to be enabled")
	}
	if clientConfig.Net.SASL.Mechanism != sarama.SASLTypePlaintext {
		t.Errorf("expected PLAIN mechanism, got %q", clientConfig.Net.SASL.Mechanism)
	}
	if clientConfig.Net.SASL.User != "user" || clientConfig.Net.SASL.Password != "secret" {
		t.Error("expected SASL credentials to be set")
	}
}

func TestBuildClientConfig_SCRAM_SetsClientGenerator(t *testing.T) {
	t.Parallel()
	clientConfig, err := buildClientConfig(TopicConfig{
		Topic:    "orders",
		Brokers:  []string{"localhost:9092"},
		Username: "user",
		Password: "secret",
		AuthType: AuthTypeScramSha512,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if clientConfig.Net.SASL.Mechanism != sarama.SASLTypeSCRAMSHA512 {
		t.Errorf("expected SCRAM-SHA-512 mechanism, got %q", clientConfig.Net.SASL.Mechanism)
	}
	if clientConfig.Net.SASL.SCRAMClientGeneratorFunc == nil {
		t.Error("expected SCRAM client generator to be set")
	}
}

func TestBuildClientConfig_AzureEventHub_AutoDetected(t *testing.T) {
	t.Parallel()
	const connectionString = "Endpoint=sb://example.servicebus.windows.net/;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessSecret=c3VwZXItc2VjcmV0"
	clientConfig, err := buildClientConfig(TopicConfig{
		Topic:    "orders",
		Brokers:  []string{"my-namespace.servicebus.windows.net:9093"},
		Password: connectionString,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !clientConfig.Net.TLS.Enable {
		t.Error("expected TLS to be enabled")
	}
	if !clientConfig.Net.SASL.Enable {
		t.Fatal("expected SASL to be enabled")
	}
	if clientConfig.Net.SASL.Mechanism != sarama.SASLTypePlaintext {
		t.Errorf("unexpected SASL mechanism %s", clientConfig.Net.SASL.Mechanism)
	}
	if clientConfig.Net.SASL.User != "$ConnectionString" {
		t.Errorf("unexpected SASL user %q", clientConfig.Net.SASL.User)
	}
	if clientConfig.Net.SASL.Password != connectionString {
		t.Errorf("expected connection string as SASL password")
	}
	if clientConfig.Net.SASL.Version != sarama.SASLHandshakeV0 {
		t.Errorf("expected SASL handshake V0")
	}
	if clientConfig.ApiVersionsRequest {
		t.Error("expected ApiVersionsRequest to be disabled")
	}
	if clientConfig.Net.KeepAlive != 180*time.Second {
		t.Errorf("unexpected keep alive %v", clientConfig.Net.KeepAlive)
	}
	if clientConfig.Producer.Compression != sarama.CompressionNone {
		t.Error("expected compression to be disabled")
	}
	if clientConfig.Producer.Timeout != 60*time.Second {
		t.Errorf("unexpected producer timeout %v", clientConfig.Producer.Timeout)
	}
	if clientConfig.Producer.MaxMessageBytes != 1000000 {
		t.Errorf("unexpected max message bytes %v", clientConfig.Producer.MaxMessageBytes)
	}
	if validateErr := clientConfig.Validate(); validateErr != nil {
		t.Errorf("Event Hubs config is rejected by Sarama: %v", validateErr)
	}
}

//nolint:gocognit // the Azure Event Hub configurator assertions cover every option branch in one test
func TestBuildClientConfigurator_AzureEventHubOptionOnlyCredentials(t *testing.T) {
	t.Parallel()
	const connectionString = "Endpoint=sb://example.servicebus.windows.net/;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessSecret=c3VwZXItc2VjcmV0"
	topicConfig := TopicConfig{
		Topic:   "orders",
		Brokers: []string{"my-namespace.servicebus.windows.net:9093"},
	}

	t.Run("option supplies connection string", func(t *testing.T) {
		t.Parallel()
		configurator, err := buildClientConfigurator(topicConfig, WithAzureEventHub(connectionString))
		if err != nil {
			t.Fatalf("expected the option to provide credentials: %v", err)
		}
		config := configurator.config
		if config.Net.SASL.Password != connectionString || config.Net.SASL.User != azureEventHubSASLUser {
			t.Fatal("expected Event Hubs SASL credentials to come from the option")
		}
		if !config.Net.TLS.Enable || config.Net.SASL.Version != sarama.SASLHandshakeV0 || config.ApiVersionsRequest {
			t.Fatal("expected the Event Hubs TLS and SASL V0 preset to remain enabled")
		}
		if config.Producer.Timeout != 60*time.Second || config.Net.KeepAlive != 180*time.Second ||
			config.Producer.MaxMessageBytes != 1000000 {
			t.Fatal("expected the Event Hubs timeout, keep-alive and message-size settings to remain unchanged")
		}
		if validateErr := config.Validate(); validateErr != nil {
			t.Fatalf("Event Hubs config is rejected by Sarama: %v", validateErr)
		}
	})

	t.Run("option order is preserved", func(t *testing.T) {
		t.Parallel()
		beforeAzure, err := buildClientConfigurator(topicConfig,
			WithTuning(func(config *sarama.Config) { config.Producer.Timeout = 15 * time.Second }),
			WithAzureEventHub(connectionString),
		)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if beforeAzure.config.Producer.Timeout != 60*time.Second {
			t.Errorf(
				"expected later Event Hubs option to override timeout, got %v",
				beforeAzure.config.Producer.Timeout,
			)
		}

		afterAzure, err := buildClientConfigurator(topicConfig,
			WithAzureEventHub(connectionString),
			WithTuning(func(config *sarama.Config) { config.Producer.Timeout = 15 * time.Second }),
		)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if afterAzure.config.Producer.Timeout != 15*time.Second {
			t.Errorf("expected later tuning option to override timeout, got %v", afterAzure.config.Producer.Timeout)
		}
	})
}

func TestBuildClientConfig_AzureEventHub_WrongUsernameErrors(t *testing.T) {
	t.Parallel()
	_, err := buildClientConfig(TopicConfig{
		Topic:    "orders",
		Brokers:  []string{"my-namespace.servicebus.windows.net:9093"},
		Username: "someuser",
		Password: "connection-string",
	})
	if err == nil {
		t.Fatal("expected an error for a username other than $ConnectionString")
	}
}

func TestBuildClientConfig_AzureEventHub_MissingPasswordErrors(t *testing.T) {
	t.Parallel()
	_, err := buildClientConfig(TopicConfig{
		Topic:    "orders",
		Brokers:  []string{"my-namespace.servicebus.windows.net:9093"},
		Username: "$ConnectionString",
	})
	if err == nil {
		t.Fatal("expected an error when no connection string is configured")
	}
}

func TestBuildClientConfig_AzureEventHub_NotDetectedForOtherBrokers(t *testing.T) {
	t.Parallel()
	clientConfig, err := buildClientConfig(TopicConfig{
		Topic:   "orders",
		Brokers: []string{"localhost:9092"},
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if clientConfig.Net.TLS.Enable {
		t.Error("expected TLS to stay disabled for non-Event-Hub brokers")
	}
	if clientConfig.Net.SASL.Enable {
		t.Error("expected SASL to stay disabled for non-Event-Hub brokers")
	}
}

func TestConfig_ObtainValuesFromEnv_Roundtrip(t *testing.T) {
	group := "orders-group"
	t.Setenv(DefaultKeyKafkaTopicsConfig, `{
		"orders": {
			"topic": "orders",
			"brokers": ["localhost:9092"],
			"consumerGroup": "`+group+`"
		}
	}`)
	config := NewConfig()
	if err := config.ObtainValuesFromEnv(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	topicConfig, ok := config.TopicConfig("orders")
	if !ok {
		t.Fatal("expected topic key 'orders'")
	}
	if topicConfig.Topic != "orders" {
		t.Errorf("unexpected topic %q", topicConfig.Topic)
	}
	if topicConfig.ConsumerGroup == nil || *topicConfig.ConsumerGroup != group {
		t.Errorf("unexpected consumer group %v", topicConfig.ConsumerGroup)
	}
}

func TestConfig_ObtainValuesFromEnv_MissingEnvDefaultsToEmpty(t *testing.T) {
	t.Parallel()
	config := NewConfig()
	if err := config.ObtainValuesFromEnv(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(config.Topics) != 0 {
		t.Errorf("expected no topics, got %v", config.Topics)
	}
}

func TestParseTopicConfigs_InitialOffsetDefaultsToNewest(t *testing.T) {
	t.Parallel()
	configs, err := parseTopicConfigs(`{
		"orders": {"topic": "orders", "brokers": ["localhost:9092"]}
	}`)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if configs["orders"].InitialOffset != InitialOffsetNewest {
		t.Errorf("expected %q, got %q", InitialOffsetNewest, configs["orders"].InitialOffset)
	}
}

func TestParseTopicConfigs_InitialOffsetIsNormalized(t *testing.T) {
	t.Parallel()
	configs, err := parseTopicConfigs(`{
		"orders": {"topic": "orders", "brokers": ["localhost:9092"], "initialOffset": " OLDEST "},
		"events": {"topic": "events", "brokers": ["localhost:9092"], "initialOffset": "Newest"}
	}`)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if configs["orders"].InitialOffset != InitialOffsetOldest {
		t.Errorf("expected %q, got %q", InitialOffsetOldest, configs["orders"].InitialOffset)
	}
	if configs["events"].InitialOffset != InitialOffsetNewest {
		t.Errorf("expected %q, got %q", InitialOffsetNewest, configs["events"].InitialOffset)
	}
}

func TestParseTopicConfigs_InvalidInitialOffsetErrors(t *testing.T) {
	t.Parallel()
	_, err := parseTopicConfigs(`{
		"orders": {"topic": "orders", "brokers": ["localhost:9092"], "initialOffset": "smallest"}
	}`)
	if err == nil {
		t.Fatal("expected error for unsupported initialOffset, got nil")
	}
}
