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

	lifecycle producerLifecycle
	drainWG   sync.WaitGroup

	closeOnce sync.Once
	closeDone chan struct{}
}

type asyncCallbackContextKey struct{}

func CreateAsyncProducer[V any](
	ctx context.Context,
	topicConfig TopicConfig,
	opts ...Option,
) (*AsyncProducer[V], error) {
	configurator, err := buildClientConfigurator(topicConfig, opts...)
	if err != nil {
		return nil, fmt.Errorf("failed to create async producer client: %s", err.Error())
	}
	clientConfig := configurator.config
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
// the broker has acknowledged the write. It can block when Sarama's input
// queue is full. Delivery callbacks run serially on one internal goroutine, so
// a slow callback can fill result and input queues and apply backpressure to
// subsequent Produce calls. Keep callbacks prompt; ctx bounds a blocked enqueue
// but does not cancel a message already accepted by Sarama. Use the
// OnDeliverySuccess and OnDeliveryError options to observe the actual outcome.
func (p *AsyncProducer[V]) Produce(
	ctx context.Context,
	key *string,
	value *V,
) error {
	message, err := buildProducerMessage(p.topic, key, value)
	if err != nil {
		return err
	}
	closeSignal, acquired := p.lifecycle.acquire()
	if !acquired {
		return ErrProducerClosed
	}
	defer p.lifecycle.release()

	select {
	case p.client.Input() <- message:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-closeSignal:
		return ErrProducerClosed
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
			p.notifySuccess(ctx, deliveryResultFrom(message))
		case producerErr, ok := <-failures:
			if !ok {
				failures = nil
				continue
			}
			p.notifyFailure(ctx, producerErr.Err)
		}
	}
}

// deliveryResultFrom converts a sarama success confirmation into the
// DeliveryResult handed to user callbacks.
func deliveryResultFrom(message *sarama.ProducerMessage) DeliveryResult {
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
	return info
}

// notifySuccess invokes the user delivery callback or, when none is
// registered, logs the delivery at debug level.
func (p *AsyncProducer[V]) notifySuccess(ctx context.Context, info DeliveryResult) {
	if p.deliverySuccess != nil {
		p.deliverySuccess(context.WithValue(ctx, asyncCallbackContextKey{}, p), info)
		return
	}
	aulogging.Logger.Ctx(ctx).Debug().
		Printf("kafka message delivered to topic = %s, partition = %d, offset = %d",
			info.Topic, info.Partition, info.Offset)
}

// notifyFailure invokes the user error callback or, when none is
// registered, logs the delivery failure at error level.
func (p *AsyncProducer[V]) notifyFailure(ctx context.Context, err error) {
	if p.deliveryError != nil {
		p.deliveryError(context.WithValue(ctx, asyncCallbackContextKey{}, p), err)
		return
	}
	aulogging.Logger.Ctx(ctx).Error().WithErr(err).
		Print("failed to deliver kafka message")
}

// Close flushes pending messages (best effort), stops the delivery
// callback goroutine and closes the producer. If ctx is canceled while the
// producer is closing, closure continues in the background. When called from
// a delivery callback with that callback's ctx, it initiates closure and
// returns so the callback can finish and the results can be drained. A blocked
// delivery callback prevents draining and can keep background shutdown from
// completing until that callback returns.
func (p *AsyncProducer[V]) Close(ctx context.Context) {
	if ctx == nil {
		ctx = context.Background()
	}
	p.lifecycle.beginClose()
	p.closeOnce.Do(func() {
		p.closeDone = make(chan struct{})
		go func() {
			p.lifecycle.wait()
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
