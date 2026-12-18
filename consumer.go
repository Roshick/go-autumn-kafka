package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/IBM/sarama"
	aulogging "github.com/StephanHCB/go-autumn-logging"
)

const (
	callbackRetryBackoff = 100 * time.Millisecond
	consumeRetryBackoff  = time.Second
)

// ReceiveCallback is invoked for every successfully unmarshalled event
// consumed from the topic. Returning an error causes the same message to be
// retried, in order, until it succeeds or the consumer session is canceled;
// the error is logged.
type ReceiveCallback[E any] func(ctx context.Context, key *string, event *E, timestamp time.Time) error

type Consumer[E any] struct {
	client       sarama.ConsumerGroup
	topicConfig  TopicConfig
	groupHandler *groupHandler[E]
	cancel       context.CancelFunc
	done         chan struct{}
	errMu        sync.Mutex
	terminalErr  error
}

func CreateConsumer[E any](
	ctx context.Context,
	topicConfig TopicConfig,
	receiveCallback ReceiveCallback[E],
	opts ...Option,
) (*Consumer[E], error) {
	if topicConfig.ConsumerGroup == nil || *topicConfig.ConsumerGroup == "" {
		return nil, fmt.Errorf("failed to create consumer group client: consumer group is missing or empty")
	}

	consumerOpts := opts
	if topicConfig.InitialOffset != "" {
		consumerOpts = append([]Option{WithInitialOffset(topicConfig.InitialOffset)}, opts...)
	}
	configurator, err := buildClientConfigurator(topicConfig, consumerOpts...)
	if err != nil {
		return nil, fmt.Errorf("failed to create consumer group client: %s", err.Error())
	}
	if configurator.initialOffsetSet {
		if err := validateInitialOffset(configurator.initialOffset); err != nil {
			return nil, fmt.Errorf("failed to create consumer group client: %w", err)
		}
	}
	clientConfig := configurator.config

	client, err := sarama.NewConsumerGroup(topicConfig.Brokers, *topicConfig.ConsumerGroup, clientConfig)
	if err != nil {
		return nil, fmt.Errorf("failed to create consumer group client: %s", err.Error())
	}

	if ctx == nil {
		ctx = context.Background()
	}
	consumerCtx, cancel := context.WithCancel(ctx)
	consumer := Consumer[E]{
		client:      client,
		topicConfig: topicConfig,
		cancel:      cancel,
		done:        make(chan struct{}),
	}
	consumer.groupHandler = &groupHandler[E]{
		receiveCallback: receiveCallback,
		onCallbackPanic: consumer.handleCallbackPanic,
	}

	go consumer.run(consumerCtx)
	return &consumer, nil
}

func (c *Consumer[E]) Close(ctx context.Context) {
	if ctx == nil {
		ctx = context.Background()
	}
	c.Stop()
	if err := c.Wait(ctx); err != nil && ctx.Err() == nil {
		aulogging.Logger.Ctx(ctx).Warn().WithErr(err).Print("kafka consumer stopped with error")
	}
}

// Stop requests that the consumer stop without waiting for callbacks or the
// underlying Sarama group. It is safe to call from a receive callback.
func (c *Consumer[E]) Stop() {
	if c.cancel != nil {
		c.cancel()
	}
}

// Wait blocks until the consumer loop and underlying Sarama group have
// stopped, or ctx is canceled. It returns any terminal error from the loop
// or from closing the Sarama group.
func (c *Consumer[E]) Wait(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	select {
	case <-c.done:
		return c.getTerminalError()
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *Consumer[E]) recordTerminalError(err error) {
	c.errMu.Lock()
	defer c.errMu.Unlock()
	c.terminalErr = errors.Join(c.terminalErr, err)
}

func (c *Consumer[E]) getTerminalError() error {
	c.errMu.Lock()
	defer c.errMu.Unlock()
	return c.terminalErr
}

func (c *Consumer[E]) handleCallbackPanic(err error) {
	c.recordTerminalError(err)
	c.Stop()
}

func (c *Consumer[E]) run(ctx context.Context) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err := recoveredError("panic in kafka consumer", recovered)
			c.recordTerminalError(err)
			aulogging.Logger.Ctx(ctx).Error().WithErr(err).Print("caught panic in kafka consumer")
		}
		if err := c.client.Close(); err != nil {
			err = fmt.Errorf("failed to close kafka consumer: %w", err)
			c.recordTerminalError(err)
			aulogging.Logger.Ctx(ctx).Warn().WithErr(err).Print("failed to close kafka consumer")
		}
		close(c.done)
	}()

	for {
		if ctx.Err() != nil {
			return
		}
		// `Consume` should be called inside an infinite loop, when a
		// server-side rebalance happens, the consumer session will need to be
		// recreated to get the new claims
		if err := c.client.Consume(ctx, []string{c.topicConfig.Topic}, c.groupHandler); err != nil {
			if errors.Is(err, sarama.ErrClosedConsumerGroup) {
				if ctx.Err() == nil {
					c.recordTerminalError(err)
				}
				return
			}
			if ctx.Err() != nil {
				return
			}
			aulogging.Logger.Ctx(ctx).Error().WithErr(err).Print("kafka consumer returned with error")
			if !waitForRetry(ctx, consumeRetryBackoff) {
				return
			}
		}
	}
}

func recoveredError(message string, recovered any) error {
	if err, ok := recovered.(error); ok {
		return fmt.Errorf("%s: %w", message, err)
	}
	return fmt.Errorf("%s: %v", message, recovered)
}

func waitForRetry(ctx context.Context, backoff time.Duration) bool {
	if ctx.Err() != nil {
		return false
	}
	timer := time.NewTimer(backoff)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return ctx.Err() == nil
	}
}

type groupHandler[E any] struct {
	receiveCallback ReceiveCallback[E]
	onCallbackPanic func(error)
}

func (h *groupHandler[E]) invokeCallback(ctx context.Context, key *string, event *E, timestamp time.Time) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = recoveredError("panic in kafka receive callback", recovered)
			if h.onCallbackPanic != nil {
				h.onCallbackPanic(err)
			}
		}
	}()
	return h.receiveCallback(ctx, key, event, timestamp)
}

// Setup is run at the beginning of a new session, before ConsumeClaim
func (h *groupHandler[E]) Setup(sarama.ConsumerGroupSession) error {
	return nil
}

// Cleanup is run at the end of a session, once all ConsumeClaim goroutines have exited
func (h *groupHandler[E]) Cleanup(sarama.ConsumerGroupSession) error {
	return nil
}

// ConsumeClaim must start a consumer loop of ConsumerGroupClaim's Messages().
// Once the Messages() channel is closed, the Handler must finish its processing
// loop and exit.
func (h *groupHandler[E]) ConsumeClaim(
	session sarama.ConsumerGroupSession,
	claim sarama.ConsumerGroupClaim,
) error {
	// NOTE:
	// Do not move the code below to a goroutine.
	// The `ConsumeClaim` itself is called within a goroutine, see:
	// https://github.com/IBM/sarama/blob/main/consumer_group.go#L27-L29
	for {
		select {
		case message, ok := <-claim.Messages():
			if !ok {
				aulogging.Logger.Ctx(session.Context()).Info().Print("message channel was closed")
				return nil
			}
			if message.Value == nil {
				continue
			}
			timestamp := message.Timestamp.UTC()
			var key *string
			if message.Key != nil {
				k := string(message.Key)
				key = &k
			}
			event := new(E)
			if err := json.Unmarshal(message.Value, event); err != nil {
				// The event cannot be decoded into the expected type, so
				// invoking the callback with a (possibly zero) event would
				// only pass along garbage. Log and skip the message instead.
				// The message is still marked as processed so a poison
				// message does not block or loop on every rebalance.
				// Do not log the raw key/value: they are attacker-
				// controlled and may contain secrets, PII, or control
				// characters (log injection). Topic, partition, offset
				// and timestamp are enough to correlate.
				aulogging.Logger.Ctx(session.Context()).Warn().WithErr(err).
					Printf("skipping event that failed to unmarshal timestamp = %v, topic = %s, partition = %d, offset = %d",
						timestamp, message.Topic, claim.Partition(), message.Offset)
				session.MarkMessage(message, "")
				continue
			}
			for {
				err := h.invokeCallback(session.Context(), key, event, timestamp)
				if err == nil {
					session.MarkMessage(message, "")
					break
				}
				aulogging.Logger.Ctx(session.Context()).Warn().WithErr(err).
					Printf("failed to perform callback on event timestamp = %v, topic = %s, partition = %d, offset = %d",
						timestamp, message.Topic, claim.Partition(), message.Offset)
				if !waitForRetry(session.Context(), callbackRetryBackoff) {
					return nil
				}
			}
		// Should return when `session.Context()` is done.
		// If not, will raise `ErrRebalanceInProgress` or `read tcp <ip>:<port>: i/o timeout` when kafka rebalance. see:
		// https://github.com/IBM/sarama/issues/1192
		case <-session.Context().Done():
			return nil
		}
	}
}
