package kafka

import (
	"context"
	"fmt"

	"github.com/IBM/sarama"
	aulogging "github.com/StephanHCB/go-autumn-logging"
)

// AsyncProducer is a type-safe Kafka producer that hands events off to
// sarama's background producer instead of waiting for each broker ack.
// Delivery results (successes and errors) can be observed via the
// Successes() and Errors() channels. Callers who need per-message
// confirmation must drain those channels; otherwise errors are logged
// automatically by the async producer's built-in handler.
type AsyncProducer[V any] struct {
	client sarama.AsyncProducer
	topic  string
}

func CreateAsyncProducer[V any](
	ctx context.Context,
	topicConfig TopicConfig,
	opts ...Option,
) (*AsyncProducer[V], error) {
	clientConfig, err := mergeConfigWithPreset(topicConfig, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to create async producer client: %s", err.Error())
	}
	clientConfig = applyOptions(clientConfig, opts...)
	clientConfig.Producer.Return.Errors = true
	clientConfig.Producer.Return.Successes = true

	client, err := sarama.NewAsyncProducer(topicConfig.Brokers, clientConfig)
	if err != nil {
		return nil, fmt.Errorf("failed to create async producer client: %s", err.Error())
	}

	return &AsyncProducer[V]{
		client: client,
		topic:  topicConfig.Topic,
	}, err
}

// Produce enqueues the marshalled event. It returns as soon as the message
// has been handed to sarama's internal channel (or ctx is done), not when
// the broker has acknowledged the write. Use Successes()/Errors() to observe
// the actual delivery outcome.
func (p *AsyncProducer[V]) Produce(
	ctx context.Context,
	key *string,
	value *V,
) error {
	message, err := buildProducerMessage(p.topic, key, value)
	if err != nil {
		return err
	}

	select {
	case p.client.Input() <- message:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Successes returns the channel of successfully delivered messages.
// It must be consumed, otherwise the producer can block once the
// successes channel fills up.
func (p *AsyncProducer[V]) Successes() <-chan *sarama.ProducerMessage {
	return p.client.Successes()
}

// Errors returns the channel of messages that could not be delivered.
// It must be consumed, otherwise the producer can block once the
// errors channel fills up.
func (p *AsyncProducer[V]) Errors() <-chan *sarama.ProducerError {
	return p.client.Errors()
}

func (p *AsyncProducer[V]) Close(ctx context.Context) {
	err := p.client.Close()
	if err != nil {
		aulogging.Logger.Ctx(ctx).Warn().WithErr(err).Print("failed to close kafka producer")
	}
}
