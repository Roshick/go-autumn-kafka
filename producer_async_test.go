package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/IBM/sarama"
	"github.com/IBM/sarama/mocks"
)

// asyncTestPayload is the event type used throughout producer_async_test.go.
type asyncTestPayload struct {
	Hello string `json:"hello"`
}

// newTestAsyncProducer wires an AsyncProducer onto a sarama async producer mock
// that reports both successes and errors, and starts the drain loop.
func newTestAsyncProducer(t *testing.T) (*AsyncProducer[asyncTestPayload], *mocks.AsyncProducer) {
	t.Helper()

	config := sarama.NewConfig()
	config.Producer.Return.Successes = true
	config.Producer.Return.Errors = true

	client := mocks.NewAsyncProducer(t, config)
	producer := &AsyncProducer[asyncTestPayload]{
		client: client,
		topic:  "test-topic",
	}

	producer.drainWG.Add(1)
	go producer.drainResults(context.Background())

	return producer, client
}

// blockedInputProducer is an sarama.AsyncProducer whose Input channel is never
// drained, so Produce blocks on the send and the caller can observe the
// context cancellation path.
type blockedInputProducer struct {
	sarama.AsyncProducer
	input chan *sarama.ProducerMessage
}

func (b *blockedInputProducer) Input() chan<- *sarama.ProducerMessage { return b.input }

func TestAsyncProduceSuccessInvokesDeliveryCallback(t *testing.T) {
	producer, client := newTestAsyncProducer(t)

	delivered := make(chan DeliveryResult, 1)
	producer.deliverySuccess = func(ctx context.Context, info DeliveryResult) { delivered <- info }

	client.ExpectInputAndSucceed()

	if err := producer.Produce(context.Background(), ptrString("key-1"), &asyncTestPayload{Hello: "world"}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	producer.Close(context.Background())

	select {
	case info := <-delivered:
		if info.Topic != "test-topic" {
			t.Errorf("expected topic %q, got %q", "test-topic", info.Topic)
		}
		if info.Key == nil || *info.Key != "key-1" {
			t.Errorf("expected key %q, got %v", "key-1", info.Key)
		}
		if info.Offset <= 0 {
			t.Errorf("expected a positive offset, got %d", info.Offset)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for the delivery success callback")
	}
}

func TestAsyncProduceErrorInvokesDeliveryErrorCallback(t *testing.T) {
	errBoom := errors.New("broker refused the message")
	producer, client := newTestAsyncProducer(t)

	failures := make(chan error, 1)
	producer.deliveryError = func(ctx context.Context, err error) { failures <- err }

	client.ExpectInputAndFail(errBoom)

	if err := producer.Produce(context.Background(), nil, &asyncTestPayload{Hello: "world"}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	producer.Close(context.Background())

	select {
	case err := <-failures:
		if !errors.Is(err, errBoom) {
			t.Fatalf("expected error %v, got %v", errBoom, err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for the delivery error callback")
	}
}

func TestAsyncDrainWithoutCallbacksFallsBackToLogging(t *testing.T) {
	// No callbacks registered: the drain loop must fall back to logging and
	// must neither panic nor deadlock.
	producer, client := newTestAsyncProducer(t)

	client.ExpectInputAndSucceed()
	client.ExpectInputAndFail(errors.New("the second message fails"))

	if err := producer.Produce(context.Background(), nil, &asyncTestPayload{Hello: "one"}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if err := producer.Produce(context.Background(), nil, &asyncTestPayload{Hello: "two"}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	producer.Close(context.Background())
}

func TestAsyncCloseWaitsForPendingResults(t *testing.T) {
	producer, client := newTestAsyncProducer(t)

	const messages = 3
	var seen []int64
	results := make(chan struct{}, messages)
	producer.deliverySuccess = func(ctx context.Context, info DeliveryResult) {
		seen = append(seen, info.Offset)
		results <- struct{}{}
	}
	for i := 0; i < messages; i++ {
		client.ExpectInputAndSucceed()
	}

	for i := 0; i < messages; i++ {
		if err := producer.Produce(context.Background(), nil, &asyncTestPayload{Hello: "world"}); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	}

	producer.Close(context.Background())

	// Close returns only after the drain goroutine finished, so every result
	// must already have been forwarded.
	for i := 0; i < messages; i++ {
		select {
		case <-results:
		default:
			t.Fatalf("expected %d delivery callbacks, got %d", messages, len(seen))
		}
	}
	if len(seen) != messages {
		t.Errorf("expected %d delivery callbacks, got %d", messages, len(seen))
	}
}

func TestAsyncProduceReturnsOnMarshalError(t *testing.T) {
	producer := &AsyncProducer[unmarshalablePayload]{
		client: &blockedInputProducer{input: make(chan *sarama.ProducerMessage)},
		topic:  "test-topic",
	}

	err := producer.Produce(context.Background(), nil, &unmarshalablePayload{Channel: make(chan int)})
	var typeErr *json.UnsupportedTypeError
	if !errors.As(err, &typeErr) {
		t.Fatalf("expected a json.UnsupportedTypeError, got %v", err)
	}
}

func TestAsyncProduceReturnsOnCancelledContext(t *testing.T) {
	producer := &AsyncProducer[asyncTestPayload]{
		client: &blockedInputProducer{input: make(chan *sarama.ProducerMessage)},
		topic:  "test-topic",
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := producer.Produce(ctx, nil, &asyncTestPayload{Hello: "world"})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}
