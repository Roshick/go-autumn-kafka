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

func TestAzureEventHubsProduceConsume(t *testing.T) {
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
	consumer, err := CreateConsumer[eventHubsSmokePayload](ctx, topicConfig, func(ctx context.Context, key *string, event *eventHubsSmokePayload, timestamp time.Time) error {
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
	}, WithAzureEventHub(connectionString))
	if err != nil {
		t.Fatalf("create Event Hubs consumer: %v", err)
	}
	t.Cleanup(func() {
		closeCtx, cancelClose := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancelClose()
		consumer.Close(closeCtx)
	})

	syncProducer, err := CreateSyncProducer[eventHubsSmokePayload](ctx, topicConfig, WithAzureEventHub(connectionString))
	if err != nil {
		t.Fatalf("create Event Hubs sync producer: %v", err)
	}
	t.Cleanup(func() {
		closeCtx, cancelClose := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancelClose()
		syncProducer.Close(closeCtx)
	})

	if err := syncProducer.Produce(ctx, nil, &eventHubsSmokePayload{ID: runID + "-sync"}); err != nil {
		t.Fatalf("produce sync Event Hubs record: %v", err)
	}
	waitForEventHubsSmokeRecord(t, ctx, received, runID+"-sync")

	deliveries := make(chan DeliveryResult, 1)
	deliveryErrors := make(chan error, 1)
	asyncProducer, err := CreateAsyncProducer[eventHubsSmokePayload](ctx, topicConfig,
		WithAzureEventHub(connectionString),
		OnDeliverySuccess(func(ctx context.Context, result DeliveryResult) { deliveries <- result }),
		OnDeliveryError(func(ctx context.Context, err error) { deliveryErrors <- err }),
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
	if err := asyncProducer.Produce(ctx, &asyncID, &eventHubsSmokePayload{ID: asyncID}); err != nil {
		t.Fatalf("enqueue async Event Hubs record: %v", err)
	}
	select {
	case result := <-deliveries:
		if result.Topic != topic || result.Key == nil || *result.Key != asyncID {
			t.Fatalf("unexpected async Event Hubs delivery result: %+v", result)
		}
	case err := <-deliveryErrors:
		t.Fatalf("async Event Hubs delivery failed: %v", err)
	case <-ctx.Done():
		t.Fatalf("timed out waiting for async Event Hubs delivery acknowledgement: %v", ctx.Err())
	}
	waitForEventHubsSmokeRecord(t, ctx, received, asyncID)
}

func waitForEventHubsSmokeRecord(t *testing.T, ctx context.Context, received <-chan string, want string) {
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
