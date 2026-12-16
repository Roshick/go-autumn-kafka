package kafka

import (
	"testing"

	"github.com/IBM/sarama"
)

// stubGetter simulates go-autumn-config-env by looking values up in a map.
func stubGetter(values map[string]string) func(string) string {
	return func(key string) string {
		return values[key]
	}
}

func TestParseTopicConfigs_NoCredentials(t *testing.T) {
	configs, err := parseTopicConfigs(`{
		"orders": {"topic": "orders", "brokers": ["localhost:9092"]}
	}`, stubGetter(nil))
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
}

func TestParseTopicConfigs_PasswordFromEnvVar(t *testing.T) {
	configs, err := parseTopicConfigs(`{
		"orders": {
			"topic": "orders",
			"brokers": ["localhost:9092"],
			"username": "user",
			"passwordEnvVar": "KAFKA_ORDERS_PASSWORD"
		}
	}`, stubGetter(map[string]string{"KAFKA_ORDERS_PASSWORD": "secret"}))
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
// PasswordEnvVar and panic.
func TestParseTopicConfigs_InlinePassword_DoesNotPanic(t *testing.T) {
	configs, err := parseTopicConfigs(`{
		"orders": {
			"topic": "orders",
			"brokers": ["localhost:9092"],
			"username": "user",
			"password": "not-an-env-var"
		}
	}`, stubGetter(map[string]string{"not-an-env-var": "inline-secret"}))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	config := configs["orders"]
	if config.Password != "inline-secret" {
		t.Errorf("expected password 'inline-secret', got %q", config.Password)
	}
}

func TestParseTopicConfigs_EmptyPasswordEnvVarErrors(t *testing.T) {
	_, err := parseTopicConfigs(`{
		"orders": {
			"topic": "orders",
			"brokers": ["localhost:9092"],
			"username": "user",
			"passwordEnvVar": "MISSING_ENV_VAR"
		}
	}`, stubGetter(nil))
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
			"password": "MISSING"
		}
	}`, stubGetter(nil))
	if err == nil {
		t.Fatal("expected error for empty inline password, got nil")
	}
}

func TestParseTopicConfigs_InvalidJSON(t *testing.T) {
	if _, err := parseTopicConfigs(`{oops`, stubGetter(nil)); err == nil {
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
		AuthType: sarama.SASLTypeSCRAMSHA512,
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

func TestDefaultConfigImpl_ObtainValues_Roundtrip(t *testing.T) {
	group := "orders-group"
	configsJSON := `{
		"orders": {
			"topic": "orders",
			"brokers": ["localhost:9092"],
			"consumerGroup": "` + group + `"
		}
	}`
	config := NewDefaultConfig()
	if err := config.ObtainValues(stubGetter(map[string]string{
		DefaultKeyKafkaTopicsConfig: configsJSON,
	})); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	topicConfig, ok := config.TopicConfigs("orders")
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
