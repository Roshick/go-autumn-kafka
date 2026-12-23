package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/IBM/sarama"
	aulogging "github.com/StephanHCB/go-autumn-logging"
)

const (
	callbackRetryInitialBackoff = 100 * time.Millisecond
	callbackRetryMaxBackoff     = 5 * time.Second
	consumeRetryBackoff         = time.Second
)

// ReceiveCallback is invoked for every successfully unmarshalled event
// consumed from the topic. With WithTombstones, it is also invoked for Kafka
// tombstones with a nil event. Returning an error causes the same message to
// be retried, in order, until it succeeds or the consumer session is canceled;
// the first error is logged and subsequent retries use capped exponential
// backoff.
type ReceiveCallback[E any] func(ctx context.Context, key *string, event *E, timestamp time.Time) error

type Consumer[E any] struct {
	client       sarama.ConsumerGroup
	topicConfig  TopicConfig
	groupHandler *groupHandler[E]
	cancel       context.CancelFunc
	done         chan struct{}
	errMu        sync.Mutex
	terminalErr  error
	stalls       *stalledPartitionTracker
}

// StalledPartition describes a partition whose current message callback is
// failing. Since is the time of the first failed callback attempt.
type StalledPartition struct {
	Topic     string
	Partition int32
	Since     time.Time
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
		if offsetErr := validateInitialOffset(configurator.initialOffset); offsetErr != nil {
			return nil, fmt.Errorf("failed to create consumer group client: %w", offsetErr)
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
	//nolint:gosec // the cancel func is intentionally handed to the Consumer and invoked on Close
	consumerCtx, cancel := context.WithCancel(ctx)
	consumer := Consumer[E]{
		client:      client,
		topicConfig: topicConfig,
		cancel:      cancel,
		done:        make(chan struct{}),
		stalls:      newStalledPartitionTracker(nil),
	}
	consumer.groupHandler = &groupHandler[E]{
		receiveCallback:   receiveCallback,
		onCallbackPanic:   consumer.handleCallbackPanic,
		stalls:            consumer.stalls,
		deliverTombstones: configurator.deliverTombstones,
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

// StalledPartitions returns a snapshot of partitions whose current message
// callback has been failing for at least minDuration. The snapshot contains
// only topic, partition, and first-failure time; it does not include message
// keys or payloads. A partition disappears after the callback succeeds or its
// claim ends, including when a rebalance revokes it.
func (c *Consumer[E]) StalledPartitions(minDuration time.Duration) []StalledPartition {
	if c.stalls == nil {
		return nil
	}
	return c.stalls.snapshot(minDuration)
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
			if !c.handleConsumeError(ctx, err) {
				return
			}
		}
	}
}

// handleConsumeError reports why Consume exited and decides whether the
// consume loop should retry. A returned false means run must stop.
func (c *Consumer[E]) handleConsumeError(ctx context.Context, err error) bool {
	if errors.Is(err, sarama.ErrClosedConsumerGroup) {
		if ctx.Err() == nil {
			c.recordTerminalError(err)
		}
		return false
	}
	if ctx.Err() != nil {
		return false
	}
	aulogging.Logger.Ctx(ctx).Error().WithErr(err).Print("kafka consumer returned with error")
	return waitForRetry(ctx, consumeRetryBackoff)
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

// callbackBackoffFactor doubles the callback retry backoff on every attempt.
const callbackBackoffFactor = 2

func nextCallbackRetryBackoff(current time.Duration) time.Duration {
	if current >= callbackRetryMaxBackoff/2 {
		return callbackRetryMaxBackoff
	}
	return current * callbackBackoffFactor
}

type stalledPartitionKey struct {
	topic     string
	partition int32
}

type claimIdentity struct{ _ byte }

type partitionStall struct {
	owner *claimIdentity
	since time.Time
}

type stalledPartitionTracker struct {
	mu     sync.Mutex
	now    func() time.Time
	active map[stalledPartitionKey]partitionStall
}

func newStalledPartitionTracker(now func() time.Time) *stalledPartitionTracker {
	if now == nil {
		now = time.Now
	}
	return &stalledPartitionTracker{now: now, active: make(map[stalledPartitionKey]partitionStall)}
}

func (s *stalledPartitionTracker) start(owner *claimIdentity, topic string, partition int32) (time.Time, bool) {
	if s == nil {
		return time.Time{}, false
	}
	key := stalledPartitionKey{topic: topic, partition: partition}
	s.mu.Lock()
	defer s.mu.Unlock()
	if stall, ok := s.active[key]; ok && stall.owner == owner {
		return stall.since, false
	}
	since := s.now()
	s.active[key] = partitionStall{owner: owner, since: since}
	return since, true
}

func (s *stalledPartitionTracker) clear(owner *claimIdentity, topic string, partition int32) {
	if s == nil {
		return
	}
	key := stalledPartitionKey{topic: topic, partition: partition}
	s.mu.Lock()
	defer s.mu.Unlock()
	if stall, ok := s.active[key]; ok && stall.owner == owner {
		delete(s.active, key)
	}
}

func (s *stalledPartitionTracker) clearClaim(owner *claimIdentity) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for key, stall := range s.active {
		if stall.owner == owner {
			delete(s.active, key)
		}
	}
}

func (s *stalledPartitionTracker) snapshot(minDuration time.Duration) []StalledPartition {
	if s == nil {
		return nil
	}
	now := s.now()
	s.mu.Lock()
	defer s.mu.Unlock()
	partitions := make([]StalledPartition, 0, len(s.active))
	for key, stall := range s.active {
		if now.Sub(stall.since) >= minDuration {
			partitions = append(partitions, StalledPartition{
				Topic:     key.topic,
				Partition: key.partition,
				Since:     stall.since,
			})
		}
	}
	sort.Slice(partitions, func(i, j int) bool {
		if partitions[i].Topic != partitions[j].Topic {
			return partitions[i].Topic < partitions[j].Topic
		}
		return partitions[i].Partition < partitions[j].Partition
	})
	return partitions
}

type groupHandler[E any] struct {
	receiveCallback   ReceiveCallback[E]
	onCallbackPanic   func(error)
	stalls            *stalledPartitionTracker
	deliverTombstones bool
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

func (h *groupHandler[E]) processMessage(
	session sarama.ConsumerGroupSession,
	claim sarama.ConsumerGroupClaim,
	owner *claimIdentity,
	message *sarama.ConsumerMessage,
	key *string,
	event *E,
	timestamp time.Time,
) bool {
	backoff := callbackRetryInitialBackoff
	warned := false
	for {
		err := h.invokeCallback(session.Context(), key, event, timestamp)
		if err == nil {
			h.stalls.clear(owner, claim.Topic(), claim.Partition())
			session.MarkMessage(message, "")
			return true
		}

		firstFailure := !warned
		if h.stalls != nil {
			_, firstFailure = h.stalls.start(owner, claim.Topic(), claim.Partition())
		}
		if firstFailure {
			aulogging.Logger.Ctx(session.Context()).Warn().WithErr(err).
				Printf("failed to perform callback on event timestamp = %v, topic = %s, partition = %d, offset = %d",
					timestamp, message.Topic, claim.Partition(), message.Offset)
		}
		warned = true
		if !waitForRetry(session.Context(), backoff) {
			return false
		}
		backoff = nextCallbackRetryBackoff(backoff)
	}
}

// Setup is run at the beginning of a new session, before ConsumeClaim.
func (h *groupHandler[E]) Setup(sarama.ConsumerGroupSession) error {
	return nil
}

// Cleanup is run at the end of a session, once all ConsumeClaim goroutines have exited.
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
	owner := &claimIdentity{}
	defer h.stalls.clearClaim(owner)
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
			if message.Value == nil && !h.deliverTombstones {
				// Kafka tombstones represent keyed deletes. Even when the
				// application does not opt in to observing them, mark them so a
				// trailing tombstone does not replay forever after restart.
				session.MarkMessage(message, "")
				continue
			}
			timestamp := message.Timestamp.UTC()
			key := claimMessageKey(message)
			event, skip := h.decodeClaimEvent(session, claim, message, timestamp)
			if skip {
				continue
			}
			if !h.processMessage(session, claim, owner, message, key, event, timestamp) {
				return nil
			}
		// Should return when `session.Context()` is done.
		// If not, will raise `ErrRebalanceInProgress` or `read tcp <ip>:<port>: i/o timeout` when kafka rebalance. see:
		// https://github.com/IBM/sarama/issues/1192
		case <-session.Context().Done():
			return nil
		}
	}
}

// claimMessageKey copies the sarama message key into a plain string pointer
// so the decoded identity does not outlive the message buffer.
func claimMessageKey(message *sarama.ConsumerMessage) *string {
	if message.Key == nil {
		return nil
	}
	key := string(message.Key)
	return &key
}

// decodeClaimEvent unmarshals the consumed value into E. The returned bool is
// true when the message must be skipped: it was either empty or undecodable,
// and has already been marked as processed so it cannot block the partition.
func (h *groupHandler[E]) decodeClaimEvent(
	session sarama.ConsumerGroupSession,
	claim sarama.ConsumerGroupClaim,
	message *sarama.ConsumerMessage,
	timestamp time.Time,
) (*E, bool) {
	if message.Value == nil {
		return nil, false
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
		return nil, true
	}
	return event, false
}
