package kafka

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/IBM/sarama"
	aulogging "github.com/StephanHCB/go-autumn-logging"
)

type SyncProducer[V any] struct {
	client sarama.SyncProducer
	topic  string
}

func CreateSyncProducer[V any](
	ctx context.Context,
	topicConfig TopicConfig,
	opts ...Option,
) (*SyncProducer[V], error) {
	clientConfig, err := mergeConfigWithPreset(topicConfig, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to create sync producer client: %s", err.Error())
	}
	clientConfig = applyOptions(clientConfig, opts...)
	clientConfig.Producer.Return.Successes = true

	client, err := sarama.NewSyncProducer(topicConfig.Brokers, clientConfig)
	if err != nil {
		return nil, fmt.Errorf("failed to create sync producer client: %s", err.Error())
	}

	return &SyncProducer[V]{
		client: client,
		topic:  topicConfig.Topic,
	}, err
}

func (p *SyncProducer[V]) Produce(
	ctx context.Context,
	key *string,
	value *V,
) error {
	message, err := buildProducerMessage(p.topic, key, value)
	if err != nil {
		return err
	}

	type sendResult struct {
		err error
	}
	results := make(chan sendResult, 1)
	go func() {
		_, _, err := p.client.SendMessage(message)
		results <- sendResult{err: err}
	}()

	select {
	case result := <-results:
		return result.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// buildProducerMessage marshals the typed value into a sarama producer message.
// Shared between the sync and the async producer.
func buildProducerMessage[V any](topic string, key *string, value *V) (*sarama.ProducerMessage, error) {
	message := &sarama.ProducerMessage{
		Topic: topic,
	}
	if key != nil {
		message.Key = sarama.StringEncoder(*key)
	}
	if value != nil {
		valueBytes, err := json.Marshal(*value)
		if err != nil {
			return nil, err
		}
		message.Value = sarama.ByteEncoder(valueBytes)
	}
	return message, nil
}

func (p *SyncProducer[V]) Close(ctx context.Context) {
	err := p.client.Close()
	if err != nil {
		aulogging.Logger.Ctx(ctx).Warn().WithErr(err).Print("failed to close kafka producer")
	}
}
