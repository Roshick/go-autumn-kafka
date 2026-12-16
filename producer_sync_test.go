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
	sent     chan *sarama.ProducerMessage
	sendFn   func(msg *sarama.ProducerMessage) (int32, int64, error)
	closeErr error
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
	return f.closeErr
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

func TestSyncProduceReturnsOnCancelledContext(t *testing.T) {
	release := make(chan struct{})
	client := &fakeSyncProducer{
		sent: make(chan *sarama.ProducerMessage, 1),
		sendFn: func(msg *sarama.ProducerMessage) (int32, int64, error) {
			<-release // block until the test lets the send goroutine finish
			return 0, 0, nil
		},
	}
	producer := &SyncProducer[syncTestPayload]{client: client, topic: "test-topic"}

	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(20 * time.Millisecond)
		cancel()
	}()

	err := producer.Produce(ctx, nil, &syncTestPayload{Hello: "world"})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}

	close(release)
	// Make sure the send goroutine has finished before the test exits.
	<-client.sent
}

func TestSyncProducerCloseLogsError(t *testing.T) {
	producer := &SyncProducer[syncTestPayload]{client: &fakeSyncProducer{closeErr: errors.New("close failed")}, topic: "test-topic"}
	// Close only logs the error; it must not panic or return anything.
	producer.Close(context.Background())
}
