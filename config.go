package kafka

import (
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"strings"

	"github.com/IBM/sarama"
	"github.com/caarlos0/env/v11"
)

const (
	// DefaultKeyKafkaTopicsConfig is the environment variable holding the
	// topic configuration: a JSON object mapping topic keys (not necessarily
	// the topic name, rather the key the application uses to produce events
	// for or consume from specific topics) to their respective configuration.
	DefaultKeyKafkaTopicsConfig = "KAFKA_TOPICS_CONFIG"
)

// Authentication mechanisms accepted in the topic config's authType field.
const (
	AuthTypePlain       = "PLAIN"
	AuthTypeScramSha256 = "SCRAM-SHA-256"
	AuthTypeScramSha512 = "SCRAM-SHA-512"
)

// rawTopicConfig is the JSON shape of a single topic entry inside
// KAFKA_TOPICS_CONFIG.
type rawTopicConfig struct {
	Topic          string   `json:"topic"`
	Brokers        []string `json:"brokers"`
	Username       string   `json:"username"`
	Password       *string  `json:"password,omitempty"`
	PasswordEnvVar *string  `json:"passwordEnvVar,omitempty"`
	ConsumerGroup  *string  `json:"consumerGroup,omitempty"`
	AuthType       string   `json:"authType"`
}

// TopicConfig is the resolved configuration for a single topic.
type TopicConfig struct {
	Topic         string
	Brokers       []string
	Username      string
	Password      string
	ConsumerGroup *string
	// AuthType is one of AuthTypePlain (default), AuthTypeScramSha256 or
	// AuthTypeScramSha512.
	AuthType string
}

// Config holds the resolved configuration for all topics.
type Config struct {
	// Topics maps topic keys (the key the application uses to produce
	// events for or consume from specific topics, not necessarily the
	// Kafka topic name) to their resolved configuration.
	Topics map[string]TopicConfig `env:"KAFKA_TOPICS_CONFIG" envDefault:"{}"`
}

// NewConfig creates an empty config.
func NewConfig() *Config {
	return &Config{}
}

// ObtainValuesFromEnv parses the KAFKA_TOPICS_CONFIG environment variable
// into the topic configs.
func (c *Config) ObtainValuesFromEnv() error {
	return env.ParseWithOptions(c, env.Options{FuncMap: map[reflect.Type]env.ParserFunc{
		reflect.TypeOf(map[string]TopicConfig{}): func(v string) (any, error) {
			return parseTopicConfigs(v)
		},
	}})
}

// TopicConfig returns the resolved config for the given topic key.
func (c *Config) TopicConfig(key string) (TopicConfig, bool) {
	topicConfig, ok := c.Topics[key]
	return topicConfig, ok
}

func parseTopicConfigs(jsonString string) (map[string]TopicConfig, error) {
	rawConfigs := make(map[string]rawTopicConfig)
	if err := json.Unmarshal([]byte(jsonString), &rawConfigs); err != nil {
		return nil, err
	}

	topicConfigs := make(map[string]TopicConfig)
	for key, rawConfig := range rawConfigs {
		password, err := resolvePassword(rawConfig)
		if err != nil {
			return nil, err
		}

		authType, err := normalizeAuthType(rawConfig.AuthType)
		if err != nil {
			return nil, fmt.Errorf("kafka topic %s: %w", rawConfig.Topic, err)
		}

		topicConfigs[key] = TopicConfig{
			Topic:         rawConfig.Topic,
			Brokers:       rawConfig.Brokers,
			Username:      rawConfig.Username,
			Password:      password,
			ConsumerGroup: rawConfig.ConsumerGroup,
			AuthType:      authType,
		}
	}
	return topicConfigs, nil
}

// resolvePassword resolves the password for a raw topic config.
// Credentials are optional: if neither a password value nor a password
// environment variable is set, the topic is configured without
// authentication. If both are set, passwordEnvVar takes precedence.
func resolvePassword(rawConfig rawTopicConfig) (string, error) {
	switch {
	case rawConfig.PasswordEnvVar != nil:
		password := os.Getenv(*rawConfig.PasswordEnvVar)
		if password == "" {
			return "", fmt.Errorf("kafka topic %s password environment variable %s is empty", rawConfig.Topic, *rawConfig.PasswordEnvVar)
		}
		return password, nil
	case rawConfig.Password != nil:
		if *rawConfig.Password == "" {
			return "", fmt.Errorf("kafka topic %s password value is empty", rawConfig.Topic)
		}
		return *rawConfig.Password, nil
	default:
		return "", nil
	}
}

func normalizeAuthType(authType string) (string, error) {
	normalized := strings.ToUpper(strings.TrimSpace(authType))
	switch normalized {
	case "", AuthTypePlain:
		return AuthTypePlain, nil
	case AuthTypeScramSha256, AuthTypeScramSha512:
		return normalized, nil
	default:
		return "", fmt.Errorf("unsupported authType %q, expected %s, %s or %s",
			authType, AuthTypePlain, AuthTypeScramSha256, AuthTypeScramSha512)
	}
}

func mergeConfigWithPreset(
	topicConfig TopicConfig,
	configPreset *sarama.Config,
) (*sarama.Config, error) {
	var clientConfig *sarama.Config
	if configPreset != nil {
		clientConfig = configPreset
	} else {
		clientConfig = sarama.NewConfig()
	}
	if topicConfig.Username == "" && topicConfig.Password == "" {
		// No credentials configured: talk to the cluster without SASL
		// (useful for local development and in-cluster setups).
		clientConfig.Net.SASL.Enable = false
		return clientConfig, nil
	}
	clientConfig.Net.SASL.User = topicConfig.Username
	clientConfig.Net.SASL.Password = topicConfig.Password
	clientConfig.Net.SASL.Enable = true
	authType := sarama.SASLMechanism(topicConfig.AuthType)
	if authType == "" {
		// Default to PLAIN if no mechanism is configured.
		authType = sarama.SASLTypePlaintext
	}
	clientConfig.Net.SASL.Mechanism = authType
	if authType == sarama.SASLTypeSCRAMSHA256 && clientConfig.Net.SASL.SCRAMClientGeneratorFunc == nil {
		clientConfig.Net.SASL.SCRAMClientGeneratorFunc = NewSha256ScramClient
	}
	if authType == sarama.SASLTypeSCRAMSHA512 && clientConfig.Net.SASL.SCRAMClientGeneratorFunc == nil {
		clientConfig.Net.SASL.SCRAMClientGeneratorFunc = NewSha512ScramClient
	}
	return clientConfig, nil
}
