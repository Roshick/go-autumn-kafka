//nolint:testpackage // the tests exercise unexported internals of the kafka package
package kafka

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/IBM/sarama"
)

func TestConsumerGroupRebalanceReplayAndResume(t *testing.T) {
	t.Parallel()
	brokersValue := os.Getenv("KAFKA_BROKERS")
	if brokersValue == "" {
		t.Skip("set KAFKA_BROKERS to run the Kafka integration test")
	}
	var brokers []string
	for broker := range strings.SplitSeq(brokersValue, ",") {
		if broker = strings.TrimSpace(broker); broker != "" {
			brokers = append(brokers, broker)
		}
	}
	if len(brokers) == 0 {
		t.Fatal("KAFKA_BROKERS does not contain any broker addresses")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	clientConfig := sarama.NewConfig()
	clientConfig.Version = sarama.V2_8_0_0
	clientConfig.Net.DialTimeout = time.Second
	clientConfig.Metadata.Retry.Max = 1
	waitForKafkaBroker(ctx, t, brokers, clientConfig)

	admin, err := sarama.NewClusterAdmin(brokers, clientConfig)
	if err != nil {
		t.Fatalf("create Kafka admin client: %v", err)
	}
	topic := fmt.Sprintf("consumer-rebalance-%d", time.Now().UnixNano())
	group := fmt.Sprintf("consumer-rebalance-group-%d", time.Now().UnixNano())
	if createErr := admin.CreateTopic(
		topic,
		&sarama.TopicDetail{NumPartitions: 1, ReplicationFactor: 1},
		false,
	); createErr != nil {
		t.Fatalf("create integration topic: %v", createErr)
	}
	t.Cleanup(func() { _ = admin.Close() })
	t.Cleanup(func() { _ = admin.DeleteTopic(topic) })

	topicConfig := TopicConfig{
		Topic:         topic,
		Brokers:       brokers,
		ConsumerGroup: &group,
		InitialOffset: InitialOffsetOldest,
	}
	producer, err := CreateSyncProducer[consumerTestPayload](ctx, topicConfig,
		WithTuning(func(config *sarama.Config) { config.Version = sarama.V2_8_0_0 }),
	)
	if err != nil {
		t.Fatalf("create integration producer: %v", err)
	}
	t.Cleanup(func() { producer.Close(context.Background()) })

	firstFailed := make(chan struct{})
	var firstFailedOnce sync.Once
	consumerA, err := CreateConsumer[consumerTestPayload](
		ctx,
		topicConfig,
		func(_ context.Context, _ *string, event *consumerTestPayload, _ time.Time) error {
			if event.Hello == "first" {
				firstFailedOnce.Do(func() { close(firstFailed) })
				return fmt.Errorf("hold first event uncommitted until rebalance")
			}
			return nil
		},
		WithTuning(func(config *sarama.Config) { config.Version = sarama.V2_8_0_0 }),
	)
	if err != nil {
		t.Fatalf("create first integration consumer: %v", err)
	}
	t.Cleanup(func() { closeIntegrationConsumer(t, consumerA) })

	if produceErr := producer.Produce(ctx, nil, &consumerTestPayload{Hello: "first"}); produceErr != nil {
		t.Fatalf("produce first integration event: %v", produceErr)
	}
	select {
	case <-firstFailed:
	case <-ctx.Done():
		t.Fatalf("first consumer did not receive the uncommitted event: %v", ctx.Err())
	}

	secondMemberEvents := make(chan string, 4)
	consumerB, err := CreateConsumer[consumerTestPayload](
		ctx,
		topicConfig,
		func(_ context.Context, _ *string, event *consumerTestPayload, _ time.Time) error {
			secondMemberEvents <- event.Hello
			return nil
		},
		WithTuning(func(config *sarama.Config) { config.Version = sarama.V2_8_0_0 }),
	)
	if err != nil {
		t.Fatalf("create second integration consumer: %v", err)
	}
	t.Cleanup(func() { closeIntegrationConsumer(t, consumerB) })
	waitForGroupMembers(ctx, t, admin, group, 2)
	closeIntegrationConsumer(t, consumerA)
	if event := receiveIntegrationEvent(ctx, t, secondMemberEvents); event != "first" {
		t.Fatalf("expected the new group member to replay the failed event, got %q", event)
	}

	closeIntegrationConsumer(t, consumerB)

	restartedEvents := make(chan string, 4)
	consumerC, err := CreateConsumer[consumerTestPayload](
		ctx,
		topicConfig,
		func(_ context.Context, _ *string, event *consumerTestPayload, _ time.Time) error {
			restartedEvents <- event.Hello
			return nil
		},
		WithTuning(func(config *sarama.Config) { config.Version = sarama.V2_8_0_0 }),
	)
	if err != nil {
		t.Fatalf("create restarted integration consumer: %v", err)
	}
	t.Cleanup(func() { closeIntegrationConsumer(t, consumerC) })
	if produceErr := producer.Produce(ctx, nil, &consumerTestPayload{Hello: "second"}); produceErr != nil {
		t.Fatalf("produce second integration event: %v", produceErr)
	}
	if event := receiveIntegrationEvent(ctx, t, restartedEvents); event != "second" {
		t.Fatalf("expected restart at the committed offset, got replayed event %q", event)
	}
}

func TestConsumerCommitsTrailingTombstoneOnCompactedTopic(t *testing.T) {
	t.Parallel()
	brokersValue := os.Getenv("KAFKA_BROKERS")
	if brokersValue == "" {
		t.Skip("set KAFKA_BROKERS to run the Kafka integration test")
	}
	var brokers []string
	for broker := range strings.SplitSeq(brokersValue, ",") {
		if broker = strings.TrimSpace(broker); broker != "" {
			brokers = append(brokers, broker)
		}
	}
	if len(brokers) == 0 {
		t.Fatal("KAFKA_BROKERS does not contain any broker addresses")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	clientConfig := sarama.NewConfig()
	clientConfig.Version = sarama.V2_8_0_0
	clientConfig.Net.DialTimeout = time.Second
	clientConfig.Metadata.Retry.Max = 1
	waitForKafkaBroker(ctx, t, brokers, clientConfig)

	admin, err := sarama.NewClusterAdmin(brokers, clientConfig)
	if err != nil {
		t.Fatalf("create Kafka admin client: %v", err)
	}
	topic := fmt.Sprintf("consumer-tombstone-%d", time.Now().UnixNano())
	group := fmt.Sprintf("consumer-tombstone-group-%d", time.Now().UnixNano())
	cleanupPolicy := "compact"
	if createErr := admin.CreateTopic(topic, &sarama.TopicDetail{
		NumPartitions:     1,
		ReplicationFactor: 1,
		ConfigEntries:     map[string]*string{"cleanup.policy": &cleanupPolicy},
	}, false); createErr != nil {
		t.Fatalf("create compacted integration topic: %v", createErr)
	}
	t.Cleanup(func() { _ = admin.Close() })
	t.Cleanup(func() { _ = admin.DeleteTopic(topic) })

	topicConfig := TopicConfig{
		Topic:         topic,
		Brokers:       brokers,
		ConsumerGroup: &group,
		InitialOffset: InitialOffsetOldest,
	}
	producer, err := CreateSyncProducer[consumerTestPayload](ctx, topicConfig,
		WithTuning(func(config *sarama.Config) { config.Version = sarama.V2_8_0_0 }),
	)
	if err != nil {
		t.Fatalf("create integration producer: %v", err)
	}
	t.Cleanup(func() { producer.Close(context.Background()) })

	received := make(chan string, 1)
	consumer, err := CreateConsumer[consumerTestPayload](
		ctx,
		topicConfig,
		func(_ context.Context, _ *string, event *consumerTestPayload, _ time.Time) error {
			if event != nil {
				received <- event.Hello
			}
			return nil
		},
		WithTuning(func(config *sarama.Config) { config.Version = sarama.V2_8_0_0 }),
	)
	if err != nil {
		t.Fatalf("create integration consumer: %v", err)
	}
	t.Cleanup(func() { closeIntegrationConsumer(t, consumer) })

	key := "delete-me"
	if produceErr := producer.Produce(ctx, &key, &consumerTestPayload{Hello: "before-tombstone"}); produceErr != nil {
		t.Fatalf("produce record before tombstone: %v", produceErr)
	}
	if produceErr := producer.Produce(ctx, &key, nil); produceErr != nil {
		t.Fatalf("produce trailing tombstone: %v", produceErr)
	}
	if event := receiveIntegrationEvent(ctx, t, received); event != "before-tombstone" {
		t.Fatalf("expected the record before the tombstone, got %q", event)
	}

	waitForCommittedOffset(ctx, t, admin, group, topic, 0, 2)
}

func waitForCommittedOffset(
	ctx context.Context,
	t *testing.T,
	admin sarama.ClusterAdmin,
	group, topic string,
	partition int32,
	want int64,
) {
	t.Helper()
	var lastOffset int64 = -1
	var lastErr error
	for {
		if offset, found, err := committedOffsetFor(admin, group, topic, partition); found {
			lastOffset = offset.offset
			lastErr = offset.err
			if offset.offset >= want && errors.Is(offset.err, sarama.ErrNoError) {
				return
			}
		} else if err != nil {
			lastErr = err
		}
		timer := time.NewTimer(250 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			t.Fatalf(
				"consumer group %q committed offset %d for %s-%d, want at least %d (last error: %v)",
				group,
				lastOffset,
				topic,
				partition,
				want,
				lastErr,
			)
		case <-timer.C:
		}
	}
}

// committedOffsetInfo carries the outcome of inspecting one offset commit.
type committedOffsetInfo struct {
	offset int64
	err    error
}

// committedOffsetFor inspects a ListConsumerGroupOffsets response and
// reports the committed offset for the given topic partition. The returned
// bool is true when the response contained a block for the partition.
func committedOffsetFor(
	admin sarama.ClusterAdmin,
	group, topic string,
	partition int32,
) (committedOffsetInfo, bool, error) {
	response, err := admin.ListConsumerGroupOffsets(group, map[string][]int32{topic: {partition}})
	if err != nil || response == nil {
		return committedOffsetInfo{}, false, err
	}
	if response.Err != sarama.ErrNoError {
		return committedOffsetInfo{}, false, response.Err
	}
	block := response.Blocks[topic][partition]
	if block == nil {
		return committedOffsetInfo{}, false, nil
	}
	return committedOffsetInfo{offset: block.Offset, err: block.Err}, true, nil
}

func waitForKafkaBroker(ctx context.Context, t *testing.T, brokers []string, config *sarama.Config) {
	t.Helper()
	for {
		admin, err := sarama.NewClusterAdmin(brokers, config)
		if err == nil {
			if closeErr := admin.Close(); closeErr != nil {
				t.Fatalf("close Kafka readiness client: %v", closeErr)
			}
			return
		}
		timer := time.NewTimer(250 * time.Millisecond)
		select {
		case <-ctx.Done():
			t.Fatalf("Kafka broker did not become ready: %v (last error: %v)", ctx.Err(), err)
		case <-timer.C:
		}
	}
}

func receiveIntegrationEvent(ctx context.Context, t *testing.T, events <-chan string) string {
	t.Helper()
	select {
	case event := <-events:
		return event
	case <-ctx.Done():
		t.Fatalf("timed out waiting for an integration event: %v", ctx.Err())
		return ""
	}
}

func waitForGroupMembers(ctx context.Context, t *testing.T, admin sarama.ClusterAdmin, group string, members int) {
	t.Helper()
	for {
		descriptions, err := admin.DescribeConsumerGroups([]string{group})
		if err == nil && len(descriptions) == 1 && len(descriptions[0].Members) >= members {
			return
		}
		timer := time.NewTimer(250 * time.Millisecond)
		select {
		case <-ctx.Done():
			t.Fatalf("consumer group did not reach %d members: %v (last error: %v)", members, ctx.Err(), err)
		case <-timer.C:
		}
	}
}

func closeIntegrationConsumer(t *testing.T, consumer *Consumer[consumerTestPayload]) {
	t.Helper()
	closeCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	consumer.Close(closeCtx)
	if err := consumer.Wait(closeCtx); err != nil {
		t.Fatalf("close integration consumer: %v", err)
	}
}
