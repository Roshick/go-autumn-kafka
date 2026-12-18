package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"

	"github.com/IBM/sarama"
	aulogging "github.com/StephanHCB/go-autumn-logging"
)

type SyncProducer[V any] struct {
	client sarama.SyncProducer
	topic  string

	closeOnce sync.Once
	closeDone chan struct{}
	closeErr  error
}

// ErrDeliveryOutcomeUnknown indicates that a sync produce call was canceled
// after Sarama submitted the message, so it may still be delivered.
var ErrDeliveryOutcomeUnknown = errors.New("kafka message delivery outcome is unknown")

func CreateSyncProducer[V any](
	ctx context.Context,
	topicConfig TopicConfig,
	opts ...Option,
) (*SyncProducer[V], error) {
	clientConfig, err := buildClientConfig(topicConfig)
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
	if err := ctx.Err(); err != nil {
		return err
	}
	message, err := buildProducerMessage(p.topic, key, value)
	if err != nil {
		return err
	}

	if contextProducer, ok := p.client.(interface {
		SendMessageContext(context.Context, *sarama.ProducerMessage) (int32, int64, error)
	}); ok {
		_, _, err = contextProducer.SendMessageContext(ctx, message)
		if err != nil && ctx.Err() != nil && !errors.Is(err, sarama.ErrMessageNotSubmitted) {
			return fmt.Errorf("%w: %w", ErrDeliveryOutcomeUnknown, err)
		}
		return err
	}

	type sendResult struct{ err error }
	results := make(chan sendResult, 1)
	go func() {
		_, _, sendErr := p.client.SendMessage(message)
		results <- sendResult{err: sendErr}
	}()

	select {
	case result := <-results:
		return result.err
	case <-ctx.Done():
		return fmt.Errorf("%w: %w", ErrDeliveryOutcomeUnknown, ctx.Err())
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
	if ctx == nil {
		ctx = context.Background()
	}
	p.closeOnce.Do(func() {
		p.closeDone = make(chan struct{})
		go func() {
			p.closeErr = p.client.Close()
			close(p.closeDone)
		}()
	})

	select {
	case <-p.closeDone:
		if p.closeErr != nil {
			aulogging.Logger.Ctx(ctx).Warn().WithErr(p.closeErr).Print("failed to close kafka producer")
		}
	case <-ctx.Done():
		aulogging.Logger.Ctx(ctx).Warn().WithErr(ctx.Err()).Print("timed out waiting for kafka producer to close")
	}
}
