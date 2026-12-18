package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/IBM/sarama"
)

func ptrString(s string) *string {
	return &s
}

// fakeSyncProducer is a hand-written sarama.SyncProducer double. It records
// every message passed to SendMessage and lets tests control the outcome.
type fakeSyncProducer struct {
	sent       chan *sarama.ProducerMessage
	sendFn     func(msg *sarama.ProducerMessage) (int32, int64, error)
	closeErr   error
	closeFn    func() error
	closeCalls int
}

func (f *fakeSyncProducer) SendMessage(msg *sarama.ProducerMessage) (int32, int64, error) {
	if f.sent != nil {
		f.sent <- msg
	}
	if f.sendFn != nil {
		return f.sendFn(msg)
	}
	return 0, 0, nil
}

func (f *fakeSyncProducer) SendMessages(msgs []*sarama.ProducerMessage) error {
	return nil
}

func (f *fakeSyncProducer) Close() error {
	f.closeCalls++
	if f.closeFn != nil {
		return f.closeFn()
	}
	return f.closeErr
}

type contextSyncProducer struct {
	*fakeSyncProducer
	sendContextFn func(context.Context, *sarama.ProducerMessage) (int32, int64, error)
}

type blockingContextSyncProducer struct {
	*fakeSyncProducer
	started chan struct{}
	release chan struct{}
}

func (p *blockingContextSyncProducer) SendMessageContext(context.Context, *sarama.ProducerMessage) (int32, int64, error) {
	close(p.started)
	<-p.release
	return 0, 0, nil
}

type blockingProducerInterceptor struct {
	started chan struct{}
	release chan struct{}
}

func (i *blockingProducerInterceptor) OnSend(*sarama.ProducerMessage) {
	close(i.started)
	<-i.release
}

func (f *contextSyncProducer) SendMessageContext(ctx context.Context, message *sarama.ProducerMessage) (int32, int64, error) {
	if f.sendContextFn != nil {
		return f.sendContextFn(ctx, message)
	}
	return f.SendMessage(message)
}

func (f *fakeSyncProducer) TxnStatus() sarama.ProducerTxnStatusFlag {
	return sarama.ProducerTxnFlagReady
}

func (f *fakeSyncProducer) IsTransactional() bool {
	return false
}

func (f *fakeSyncProducer) BeginTxn() error  { return nil }
func (f *fakeSyncProducer) CommitTxn() error { return nil }
func (f *fakeSyncProducer) AbortTxn() error  { return nil }

func (f *fakeSyncProducer) AddOffsetsToTxn(offsets map[string][]*sarama.PartitionOffsetMetadata, groupId string) error {
	return nil
}

func (f *fakeSyncProducer) AddOffsetsToTxnWithGroupMetadata(offsets map[string][]*sarama.PartitionOffsetMetadata, groupMetadata *sarama.ConsumerGroupMetadata) error {
	return nil
}

func (f *fakeSyncProducer) AddMessageToTxn(msg *sarama.ConsumerMessage, groupId string, metadata *string) error {
	return nil
}

func (f *fakeSyncProducer) AddMessageToTxnWithGroupMetadata(msg *sarama.ConsumerMessage, groupMetadata *sarama.ConsumerGroupMetadata, metadata *string) error {
	return nil
}

type syncTestPayload struct {
	Hello string `json:"hello"`
}

// unmarshalablePayload always fails to marshal to JSON, which lets us
// exercise the marshal error path through the generic producers.
type unmarshalablePayload struct {
	Channel chan int `json:"channel"`
}

func TestBuildProducerMessage(t *testing.T) {
	t.Run("no key and no value", func(t *testing.T) {
		message, err := buildProducerMessage[syncTestPayload]("test-topic", nil, nil)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if message.Topic != "test-topic" {
			t.Errorf("expected topic %q, got %q", "test-topic", message.Topic)
		}
		if message.Key != nil {
			t.Errorf("expected no key, got %v", message.Key)
		}
		if message.Value != nil {
			t.Errorf("expected no value, got %v", message.Value)
		}
	})

	t.Run("with key", func(t *testing.T) {
		message, err := buildProducerMessage[syncTestPayload]("test-topic", ptrString("key-1"), nil)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		encoded, encErr := message.Key.Encode()
		if encErr != nil {
			t.Fatalf("unexpected encode error: %v", encErr)
		}
		if string(encoded) != "key-1" {
			t.Errorf("expected key %q, got %q", "key-1", string(encoded))
		}
		if message.Value != nil {
			t.Errorf("expected no value, got %v", message.Value)
		}
	})

	t.Run("with value", func(t *testing.T) {
		message, err := buildProducerMessage("test-topic", nil, &syncTestPayload{Hello: "world"})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		encoded, encErr := message.Value.Encode()
		if encErr != nil {
			t.Fatalf("unexpected encode error: %v", encErr)
		}
		var decoded syncTestPayload
		if err := json.Unmarshal(encoded, &decoded); err != nil {
			t.Fatalf("unexpected unmarshal error: %v", err)
		}
		if decoded.Hello != "world" {
			t.Errorf("expected hello %q, got %q", "world", decoded.Hello)
		}
	})

	t.Run("marshal error", func(t *testing.T) {
		unmarshalable := make(chan int)
		_, err := buildProducerMessage("test-topic", nil, &unmarshalable)
		if err == nil {
			t.Fatal("expected a marshal error, got nil")
		}
	})
}

func TestSyncProduceSuccess(t *testing.T) {
	client := &fakeSyncProducer{sent: make(chan *sarama.ProducerMessage, 1)}
	producer := &SyncProducer[syncTestPayload]{client: client, topic: "test-topic"}

	err := producer.Produce(context.Background(), ptrString("key-1"), &syncTestPayload{Hello: "world"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	select {
	case message := <-client.sent:
		if message.Topic != "test-topic" {
			t.Errorf("expected topic %q, got %q", "test-topic", message.Topic)
		}
		key, _ := message.Key.Encode()
		if string(key) != "key-1" {
			t.Errorf("expected key %q, got %q", "key-1", string(key))
		}
		value, _ := message.Value.Encode()
		if string(value) != `{"hello":"world"}` {
			t.Errorf("expected marshalled value, got %s", string(value))
		}
	default:
		t.Fatal("expected the message to be sent to the broker")
	}
}

func TestSyncProduceReturnsBrokerError(t *testing.T) {
	errBoom := errors.New("broker went away")
	client := &fakeSyncProducer{
		sent: make(chan *sarama.ProducerMessage, 1),
		sendFn: func(msg *sarama.ProducerMessage) (int32, int64, error) {
			return 0, 0, errBoom
		},
	}
	producer := &SyncProducer[syncTestPayload]{client: client, topic: "test-topic"}

	err := producer.Produce(context.Background(), nil, &syncTestPayload{Hello: "world"})
	if !errors.Is(err, errBoom) {
		t.Fatalf("expected error %v, got %v", errBoom, err)
	}
}

func TestSyncProduceReturnsMarshalError(t *testing.T) {
	producer := &SyncProducer[unmarshalablePayload]{client: nil, topic: "test-topic"}

	err := producer.Produce(context.Background(), nil, &unmarshalablePayload{Channel: make(chan int)})
	if err == nil {
		t.Fatal("expected a marshal error, got nil")
	}
}

func TestSyncProduceReturnsOnCanceledContext(t *testing.T) {
	sendStarted := make(chan struct{})
	client := &contextSyncProducer{
		fakeSyncProducer: &fakeSyncProducer{sent: make(chan *sarama.ProducerMessage, 1)},
		sendContextFn: func(ctx context.Context, msg *sarama.ProducerMessage) (int32, int64, error) {
			close(sendStarted)
			<-ctx.Done()
			return 0, 0, ctx.Err()
		},
	}
	producer := &SyncProducer[syncTestPayload]{client: client, topic: "test-topic"}

	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() {
		result <- producer.Produce(ctx, nil, &syncTestPayload{Hello: "world"})
	}()
	<-sendStarted
	cancel()
	err := <-result
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if !errors.Is(err, ErrDeliveryOutcomeUnknown) {
		t.Errorf("expected an unknown delivery outcome, got %v", err)
	}
}

func TestSyncProduceCanceledAfterSaramaSubmissionMayStillDeliver(t *testing.T) {
	seedBroker := sarama.NewMockBroker(t, 1)
	defer seedBroker.Close()
	leader := sarama.NewMockBroker(t, 2)
	defer leader.Close()
	metadata := new(sarama.MetadataResponse)
	metadata.AddBroker(leader.Addr(), leader.BrokerID())
	metadata.AddTopicPartition("test-topic", 0, leader.BrokerID(), nil, nil, nil, sarama.ErrNoError)
	seedBroker.Returns(metadata)
	response := new(sarama.ProduceResponse)
	response.AddTopicPartition("test-topic", 0, sarama.ErrNoError)
	leader.Returns(response)

	interceptor := &blockingProducerInterceptor{started: make(chan struct{}), release: make(chan struct{})}
	config := sarama.NewConfig()
	config.ApiVersionsRequest = false
	config.Producer.Return.Successes = true
	config.Producer.Interceptors = []sarama.ProducerInterceptor{interceptor}
	client, err := sarama.NewSyncProducer([]string{seedBroker.Addr()}, config)
	if err != nil {
		t.Fatalf("failed to create Sarama producer: %v", err)
	}
	producer := &SyncProducer[syncTestPayload]{client: client, topic: "test-topic"}
	defer func() {
		select {
		case <-interceptor.release:
		default:
			close(interceptor.release)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		producer.Close(ctx)
	}()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- producer.Produce(ctx, nil, &syncTestPayload{Hello: "world"}) }()
	select {
	case <-interceptor.started:
	case <-time.After(5 * time.Second):
		t.Fatal("message was not submitted to Sarama")
	}
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) || !errors.Is(err, ErrDeliveryOutcomeUnknown) {
			t.Fatalf("expected canceled context with unknown outcome, got %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("canceled send did not return")
	}
	close(interceptor.release)
	closeCtx, closeCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer closeCancel()
	producer.Close(closeCtx)
	if closeCtx.Err() != nil {
		t.Fatal("producer did not finish closing")
	}
	found := false
	for _, request := range leader.History() {
		if _, ok := request.Request.(*sarama.ProduceRequest); ok {
			found = true
		}
	}
	if !found {
		t.Fatal("expected the broker to receive the message after cancellation")
	}
}

func TestSyncProducePreCanceledContextDoesNotSend(t *testing.T) {
	client := &fakeSyncProducer{sent: make(chan *sarama.ProducerMessage, 1)}
	producer := &SyncProducer[syncTestPayload]{client: client, topic: "test-topic"}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := producer.Produce(ctx, nil, &syncTestPayload{Hello: "world"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if len(client.sent) != 0 {
		t.Fatal("expected no send when the context was already canceled")
	}
}

func TestSyncProducerCloseIsBoundedAndIdempotent(t *testing.T) {
	closeStarted := make(chan struct{})
	releaseClose := make(chan struct{})
	client := &fakeSyncProducer{closeFn: func() error {
		close(closeStarted)
		<-releaseClose
		return nil
	}}
	producer := &SyncProducer[syncTestPayload]{client: client}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	producer.Close(ctx)
	<-closeStarted
	if client.closeCalls != 1 {
		t.Fatalf("expected close to start once, got %d calls", client.closeCalls)
	}

	close(releaseClose)
	producer.Close(context.Background())
	if client.closeCalls != 1 {
		t.Errorf("expected repeated Close to reuse the original shutdown, got %d calls", client.closeCalls)
	}
}

func TestSyncProducerCloseLogsError(t *testing.T) {
	producer := &SyncProducer[syncTestPayload]{client: &fakeSyncProducer{closeErr: errors.New("close failed")}, topic: "test-topic"}
	// Close only logs the error; it must not panic or return anything.
	producer.Close(context.Background())
}

func TestSyncCloseWaitsForActiveSendAndRejectsLateProduce(t *testing.T) {
	closeStarted := make(chan struct{})
	client := &blockingContextSyncProducer{
		fakeSyncProducer: &fakeSyncProducer{closeFn: func() error {
			close(closeStarted)
			return nil
		}},
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
	producer := &SyncProducer[syncTestPayload]{client: client, topic: "test-topic"}
	produceResult := make(chan error, 1)
	go func() {
		produceResult <- producer.Produce(context.Background(), nil, &syncTestPayload{Hello: "in flight"})
	}()
	select {
	case <-client.started:
	case <-time.After(5 * time.Second):
		t.Fatal("send did not start")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	producer.Close(ctx)
	if ctx.Err() == nil {
		t.Fatal("expected Close to respect its context while the send is active")
	}
	select {
	case <-closeStarted:
		t.Fatal("Sarama producer closed before the active send completed")
	default:
	}
	if err := producer.Produce(context.Background(), nil, &syncTestPayload{Hello: "late"}); !errors.Is(err, ErrProducerClosed) {
		t.Fatalf("expected late produce to be rejected, got %v", err)
	}

	close(client.release)
	if err := <-produceResult; err != nil {
		t.Fatalf("unexpected active send error: %v", err)
	}
	select {
	case <-closeStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("Sarama producer did not close after the active send completed")
	}
	producer.Close(context.Background())
}
