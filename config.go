package kafka

import (
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"strings"
	"time"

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
	InitialOffset  string   `json:"initialOffset"`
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
	// InitialOffset selects where a consumer starts consuming a partition
	// when Kafka has no committed offset. It is either InitialOffsetNewest
	// (default) or InitialOffsetOldest.
	InitialOffset InitialOffset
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
		reflect.TypeFor[map[string]TopicConfig](): func(v string) (any, error) {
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

		initialOffset, err := normalizeInitialOffset(rawConfig.InitialOffset)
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
			InitialOffset: initialOffset,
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
			return "", fmt.Errorf(
				"kafka topic %s password environment variable %s is empty",
				rawConfig.Topic,
				*rawConfig.PasswordEnvVar,
			)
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

func normalizeInitialOffset(initialOffset string) (InitialOffset, error) {
	switch normalized := InitialOffset(strings.ToLower(strings.TrimSpace(initialOffset))); normalized {
	case "", InitialOffsetNewest:
		return InitialOffsetNewest, nil
	case InitialOffsetOldest:
		return InitialOffsetOldest, nil
	default:
		return "", fmt.Errorf("unsupported initialOffset %q, expected %q or %q",
			initialOffset, InitialOffsetOldest, InitialOffsetNewest)
	}
}

// Azure Event Hubs detection and configuration.
const (
	// azureEventHubDomain is the domain of all Azure Event Hubs (and
	// Service Bus) Kafka endpoints; broker addresses containing it are
	// treated as Event Hubs.
	azureEventHubDomain = ".servicebus.windows.net"
	// azureEventHubSASLUser is the fixed SASL username Event Hubs
	// requires; the connection string is passed as the password.
	azureEventHubSASLUser = "$ConnectionString"
	// azureEventHubKeepAlive keeps the load balancer from dropping idle
	// connections by refreshing them well before its idle timeout.
	azureEventHubKeepAlive = 180 * time.Second
	// azureEventHubProduceTimeout bounds how long a produce request may
	// block before the client gives up on it.
	azureEventHubProduceTimeout = 60 * time.Second
	// azureEventHubMaxMessageBytes is the largest message Event Hubs
	// accepts per produce request.
	azureEventHubMaxMessageBytes = 1000000
)

// isAzureEventHub reports whether any broker address points at Azure Event
// Hubs, which allows the Event Hub specific client configuration to be
// applied automatically.
func isAzureEventHub(topicConfig TopicConfig) bool {
	for _, broker := range topicConfig.Brokers {
		if strings.Contains(broker, azureEventHubDomain) {
			return true
		}
	}
	return false
}

// buildAzureEventHubConfig builds the sarama configuration for a topic
// whose brokers point at Azure Event Hubs. The connection string is taken
// from the topic config's password (via password or passwordEnvVar), or can
// be supplied later by an option.
func buildAzureEventHubConfig(topicConfig TopicConfig) (*sarama.Config, error) {
	if topicConfig.Username != "" && topicConfig.Username != azureEventHubSASLUser {
		return nil, fmt.Errorf(
			"kafka topic %s: azure event hub auto-detected but username %q is set; the username must be omitted or be %q",
			topicConfig.Topic,
			topicConfig.Username,
			azureEventHubSASLUser,
		)
	}
	clientConfig := sarama.NewConfig()
	applyAzureEventHubConfig(clientConfig, topicConfig.Password)
	return clientConfig, nil
}

// applyAzureEventHubConfig applies the settings that Azure Event Hubs
// expects: TLS with SASL/PLAIN authentication (the fixed "$ConnectionString"
// username and the connection string as the password, using the V0 handshake
// Event Hubs implements), an aggressive keep-alive to keep the load balancer
// from dropping idle connections, no compression, a 60s produce timeout and
// a 1MB max message size.
func applySASLAuth(clientConfig *sarama.Config, topicConfig TopicConfig) {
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
		clientConfig.Net.SASL.SCRAMClientGeneratorFunc = newSha256ScramClient
	}
	if authType == sarama.SASLTypeSCRAMSHA512 && clientConfig.Net.SASL.SCRAMClientGeneratorFunc == nil {
		clientConfig.Net.SASL.SCRAMClientGeneratorFunc = newSha512ScramClient
	}
}

func applyAzureEventHubConfig(clientConfig *sarama.Config, connectionString string) {
	clientConfig.Net.TLS.Enable = true
	clientConfig.Net.KeepAlive = azureEventHubKeepAlive

	clientConfig.Net.SASL.Enable = true
	clientConfig.Net.SASL.Mechanism = sarama.SASLTypePlaintext
	clientConfig.Net.SASL.User = azureEventHubSASLUser
	clientConfig.Net.SASL.Password = connectionString
	// Event Hubs implements the V0 SASL handshake only, and sarama
	// requires the ApiVersions request to be disabled whenever the
	// V0 handshake is used.
	clientConfig.Net.SASL.Version = sarama.SASLHandshakeV0
	clientConfig.ApiVersionsRequest = false

	clientConfig.Producer.Compression = sarama.CompressionNone
	clientConfig.Producer.Timeout = azureEventHubProduceTimeout
	clientConfig.Producer.MaxMessageBytes = azureEventHubMaxMessageBytes
}

func buildClientConfig(
	topicConfig TopicConfig,
) (*sarama.Config, error) {
	configurator, err := buildClientConfigurator(topicConfig)
	if err != nil {
		return nil, err
	}
	return configurator.config, nil
}

func buildClientConfigurator(topicConfig TopicConfig, opts ...Option) (*clientConfigurator, error) {
	clientConfig := sarama.NewConfig()
	if isAzureEventHub(topicConfig) {
		var err error
		clientConfig, err = buildAzureEventHubConfig(topicConfig)
		if err != nil {
			return nil, err
		}
	} else if topicConfig.Username != "" || topicConfig.Password != "" {
		applySASLAuth(clientConfig, topicConfig)
	}

	configurator := &clientConfigurator{config: clientConfig}
	for _, opt := range opts {
		if opt != nil {
			opt.apply(configurator)
		}
	}

	if isAzureEventHub(topicConfig) && configurator.config.Net.SASL.Password == "" {
		return nil, fmt.Errorf(
			"kafka topic %s: azure event hub auto-detected but no connection string is configured; set passwordEnvVar or pass WithAzureEventHub(connectionString)",
			topicConfig.Topic,
		)
	}
	return configurator, nil
}
