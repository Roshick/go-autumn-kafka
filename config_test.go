package kafka

import (
	"testing"

	"github.com/IBM/sarama"
)

func TestParseTopicConfigs_NoCredentials(t *testing.T) {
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
	_, err := parseTopicConfigs(`{
		"orders": {"topic": "orders", "brokers": ["localhost:9092"], "authType": "KERBEROS"}
	}`)
	if err == nil {
		t.Fatal("expected error for unsupported authType, got nil")
	}
}

func TestParseTopicConfigs_AuthTypeIsNormalized(t *testing.T) {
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
	if _, err := parseTopicConfigs(`{oops`); err == nil {
		t.Fatal("expected error for invalid json, got nil")
	}
}

func TestMergeConfigWithPreset_NoCredentials_DisablesSASL(t *testing.T) {
	clientConfig, err := mergeConfigWithPreset(TopicConfig{
		Topic:   "orders",
		Brokers: []string{"localhost:9092"},
	}, nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if clientConfig.Net.SASL.Enable {
		t.Error("expected SASL to be disabled without credentials")
	}
}

func TestMergeConfigWithPreset_DefaultsToPlain(t *testing.T) {
	clientConfig, err := mergeConfigWithPreset(TopicConfig{
		Topic:    "orders",
		Brokers:  []string{"localhost:9092"},
		Username: "user",
		Password: "secret",
	}, nil)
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

func TestMergeConfigWithPreset_SCRAM_SetsClientGenerator(t *testing.T) {
	clientConfig, err := mergeConfigWithPreset(TopicConfig{
		Topic:    "orders",
		Brokers:  []string{"localhost:9092"},
		Username: "user",
		Password: "secret",
		AuthType: AuthTypeScramSha512,
	}, nil)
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
	config := NewConfig()
	if err := config.ObtainValuesFromEnv(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(config.Topics) != 0 {
		t.Errorf("expected no topics, got %v", config.Topics)
	}
}
