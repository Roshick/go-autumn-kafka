package kafka

import (
	"context"
	"fmt"
	"sync"

	"github.com/IBM/sarama"
	aulogging "github.com/StephanHCB/go-autumn-logging"
)

// DeliveryResult describes a message that the async producer delivered.
type DeliveryResult struct {
	Topic     string
	Partition int32
	Offset    int64
	Key       *string
}

// AsyncProducer is a type-safe Kafka producer that hands events off to
// sarama's background producer instead of waiting for each broker ack.
// Delivery outcomes are reported through the OnDeliverySuccess and
// OnDeliveryError options; without them they are logged automatically.
// Callers who need per-message confirmation must register callbacks,
// otherwise the producer would have nowhere to send them.
type AsyncProducer[V any] struct {
	client sarama.AsyncProducer
	topic  string

	deliverySuccess func(ctx context.Context, info DeliveryResult)
	deliveryError   func(ctx context.Context, err error)

	drainWG sync.WaitGroup

	closeOnce sync.Once
	closeDone chan struct{}
}

type asyncCallbackContextKey struct{}

func CreateAsyncProducer[V any](
	ctx context.Context,
	topicConfig TopicConfig,
	opts ...Option,
) (*AsyncProducer[V], error) {
	clientConfig, err := buildClientConfig(topicConfig)
	if err != nil {
		return nil, fmt.Errorf("failed to create async producer client: %s", err.Error())
	}
	configurator := &clientConfigurator{config: clientConfig}
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		opt.apply(configurator)
	}
	clientConfig = configurator.config
	clientConfig.Producer.Return.Errors = true
	clientConfig.Producer.Return.Successes = true

	client, err := sarama.NewAsyncProducer(topicConfig.Brokers, clientConfig)
	if err != nil {
		return nil, fmt.Errorf("failed to create async producer client: %s", err.Error())
	}

	producer := &AsyncProducer[V]{
		client:          client,
		topic:           topicConfig.Topic,
		deliverySuccess: configurator.deliverySuccess,
		deliveryError:   configurator.deliveryError,
	}
	producer.drainWG.Add(1)
	go producer.drainResults(ctx)

	return producer, nil
}

// Produce enqueues the marshalled event. It returns as soon as the message
// has been handed to sarama's internal channel (or ctx is done), not when
// the broker has acknowledged the write. Use the OnDeliverySuccess and
// OnDeliveryError options to observe the actual delivery outcome.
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

// drainResults forwards sarama's delivery acknowledgements to the
// registered callbacks (or the logger) until the producer is closed.
// sarama closes both channels when Close() flushes and shuts down.
func (p *AsyncProducer[V]) drainResults(ctx context.Context) {
	defer p.drainWG.Done()

	successes := p.client.Successes()
	failures := p.client.Errors()
	for successes != nil || failures != nil {
		select {
		case message, ok := <-successes:
			if !ok {
				successes = nil
				continue
			}
			info := DeliveryResult{
				Topic:     message.Topic,
				Partition: message.Partition,
				Offset:    message.Offset,
			}
			if message.Key != nil {
				if encoded, encErr := message.Key.Encode(); encErr == nil {
					key := string(encoded)
					info.Key = &key
				}
			}
			if p.deliverySuccess != nil {
				p.deliverySuccess(context.WithValue(ctx, asyncCallbackContextKey{}, p), info)
			} else {
				aulogging.Logger.Ctx(ctx).Debug().
					Printf("kafka message delivered to topic = %s, partition = %d, offset = %d",
						info.Topic, info.Partition, info.Offset)
			}
		case producerErr, ok := <-failures:
			if !ok {
				failures = nil
				continue
			}
			if p.deliveryError != nil {
				p.deliveryError(context.WithValue(ctx, asyncCallbackContextKey{}, p), producerErr.Err)
			} else {
				aulogging.Logger.Ctx(ctx).Error().WithErr(producerErr.Err).
					Print("failed to deliver kafka message")
			}
		}
	}
}

// Close flushes pending messages (best effort), stops the delivery
// callback goroutine and closes the producer. If ctx is canceled while the
// producer is closing, closure continues in the background. When called from
// a delivery callback with that callback's ctx, it initiates closure and
// returns so the callback can finish and the results can be drained.
func (p *AsyncProducer[V]) Close(ctx context.Context) {
	if ctx == nil {
		ctx = context.Background()
	}
	p.closeOnce.Do(func() {
		p.closeDone = make(chan struct{})
		go func() {
			p.client.AsyncClose()
			p.drainWG.Wait()
			close(p.closeDone)
		}()
	})

	if ctx.Value(asyncCallbackContextKey{}) == p {
		return
	}
	select {
	case <-p.closeDone:
	case <-ctx.Done():
		aulogging.Logger.Ctx(ctx).Warn().WithErr(ctx.Err()).Print("timed out waiting for kafka producer to close")
	}
}
