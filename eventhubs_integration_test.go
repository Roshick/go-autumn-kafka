//nolint:testpackage // the tests exercise unexported internals of the kafka package
package kafka

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"
)

type eventHubsSmokePayload struct {
	ID string `json:"id"`
}

//nolint:gocognit // the smoke test drives sync and async produce/consume end to end in one flow
func TestAzureEventHubsProduceConsume(t *testing.T) {
	t.Parallel()
	broker := os.Getenv("EVENT_HUBS_BROKER")
	topic := os.Getenv("EVENT_HUBS_TOPIC")
	group := os.Getenv("EVENT_HUBS_CONSUMER_GROUP")
	connectionString := os.Getenv("EVENT_HUBS_CONNECTION_STRING")
	if broker == "" && topic == "" && group == "" && connectionString == "" {
		t.Skip("set Event Hubs environment variables to run the live smoke test")
	}
	for name, value := range map[string]string{
		"EVENT_HUBS_BROKER":            broker,
		"EVENT_HUBS_TOPIC":             topic,
		"EVENT_HUBS_CONSUMER_GROUP":    group,
		"EVENT_HUBS_CONNECTION_STRING": connectionString,
	} {
		if value == "" {
			t.Fatalf("%s must be set to run the Event Hubs smoke test", name)
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	consumerGroup := group
	topicConfig := TopicConfig{
		Topic:         topic,
		Brokers:       []string{broker},
		ConsumerGroup: &consumerGroup,
		InitialOffset: InitialOffsetOldest,
	}
	runID := fmt.Sprintf("smoke-%d", time.Now().UnixNano())
	received := make(chan string, 2)
	consumer, err := CreateConsumer[eventHubsSmokePayload](
		ctx,
		topicConfig,
		func(ctx context.Context, _ *string, event *eventHubsSmokePayload, _ time.Time) error {
			if event == nil {
				return nil
			}
			if event.ID == runID+"-sync" || event.ID == runID+"-async" {
				select {
				case received <- event.ID:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			return nil
		},
		WithAzureEventHub(connectionString),
	)
	if err != nil {
		t.Fatalf("create Event Hubs consumer: %v", err)
	}
	t.Cleanup(func() {
		closeCtx, cancelClose := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancelClose()
		consumer.Close(closeCtx)
	})

	syncProducer, err := CreateSyncProducer[eventHubsSmokePayload](
		ctx,
		topicConfig,
		WithAzureEventHub(connectionString),
	)
	if err != nil {
		t.Fatalf("create Event Hubs sync producer: %v", err)
	}
	t.Cleanup(func() {
		closeCtx, cancelClose := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancelClose()
		syncProducer.Close(closeCtx)
	})

	if produceErr := syncProducer.Produce(ctx, nil, &eventHubsSmokePayload{ID: runID + "-sync"}); produceErr != nil {
		t.Fatalf("produce sync Event Hubs record: %v", produceErr)
	}
	waitForEventHubsSmokeRecord(ctx, t, received, runID+"-sync")

	deliveries := make(chan DeliveryResult, 1)
	deliveryErrors := make(chan error, 1)
	asyncProducer, err := CreateAsyncProducer[eventHubsSmokePayload](ctx, topicConfig,
		WithAzureEventHub(connectionString),
		OnDeliverySuccess(func(_ context.Context, result DeliveryResult) { deliveries <- result }),
		OnDeliveryError(func(_ context.Context, err error) { deliveryErrors <- err }),
	)
	if err != nil {
		t.Fatalf("create Event Hubs async producer: %v", err)
	}
	t.Cleanup(func() {
		closeCtx, cancelClose := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancelClose()
		asyncProducer.Close(closeCtx)
	})

	asyncID := runID + "-async"
	if produceErr := asyncProducer.Produce(ctx, &asyncID, &eventHubsSmokePayload{ID: asyncID}); produceErr != nil {
		t.Fatalf("enqueue async Event Hubs record: %v", produceErr)
	}
	select {
	case result := <-deliveries:
		if result.Topic != topic || result.Key == nil || *result.Key != asyncID {
			t.Fatalf("unexpected async Event Hubs delivery result: %+v", result)
		}
	case deliveryErr := <-deliveryErrors:
		t.Fatalf("async Event Hubs delivery failed: %v", deliveryErr)
	case <-ctx.Done():
		t.Fatalf("timed out waiting for async Event Hubs delivery acknowledgement: %v", ctx.Err())
	}
	waitForEventHubsSmokeRecord(ctx, t, received, asyncID)
}

func waitForEventHubsSmokeRecord(ctx context.Context, t *testing.T, received <-chan string, want string) {
	t.Helper()
	for {
		select {
		case got := <-received:
			if got == want {
				return
			}
		case <-ctx.Done():
			t.Fatalf("timed out waiting for Event Hubs readback of %q: %v", want, ctx.Err())
		}
	}
}
