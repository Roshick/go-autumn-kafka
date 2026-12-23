//nolint:testpackage // the tests exercise unexported internals of the kafka package
package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"testing/synctest"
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

type lifecycleTestAsyncProducer struct {
	sarama.AsyncProducer

	input          chan *sarama.ProducerMessage
	inputRequested chan struct{}
	successes      chan *sarama.ProducerMessage
	failures       chan *sarama.ProducerError
	closeStarted   chan struct{}
}

func (p *lifecycleTestAsyncProducer) Input() chan<- *sarama.ProducerMessage {
	select {
	case p.inputRequested <- struct{}{}:
	default:
	}
	return p.input
}

func (p *lifecycleTestAsyncProducer) Successes() <-chan *sarama.ProducerMessage { return p.successes }
func (p *lifecycleTestAsyncProducer) Errors() <-chan *sarama.ProducerError      { return p.failures }

func (p *lifecycleTestAsyncProducer) AsyncClose() {
	close(p.closeStarted)
	close(p.successes)
	close(p.failures)
}

type blockingCloseAsyncProducer struct {
	sarama.AsyncProducer

	closeStarted chan struct{}
	releaseClose chan struct{}
	successes    chan *sarama.ProducerMessage
	failures     chan *sarama.ProducerError
	closeCalls   int
}

func (p *blockingCloseAsyncProducer) AsyncClose() {
	p.closeCalls++
	close(p.closeStarted)
	<-p.releaseClose
	close(p.successes)
	close(p.failures)
}

func (p *blockingCloseAsyncProducer) Successes() <-chan *sarama.ProducerMessage { return p.successes }
func (p *blockingCloseAsyncProducer) Errors() <-chan *sarama.ProducerError      { return p.failures }

type notifyingAsyncProducer struct {
	sarama.AsyncProducer

	shutdownStarted chan struct{}
}

func (p *notifyingAsyncProducer) Close() error {
	err := p.AsyncProducer.Close()
	close(p.shutdownStarted)
	return err
}

func (p *notifyingAsyncProducer) AsyncClose() {
	p.AsyncProducer.AsyncClose()
	close(p.shutdownStarted)
}

func TestAsyncProduceSuccessInvokesDeliveryCallback(t *testing.T) {
	t.Parallel()
	producer, client := newTestAsyncProducer(t)

	delivered := make(chan DeliveryResult, 1)
	producer.deliverySuccess = func(_ context.Context, info DeliveryResult) { delivered <- info }

	client.ExpectInputAndSucceed()

	if err := producer.Produce(context.Background(), new("key-1"), &asyncTestPayload{Hello: "world"}); err != nil {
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
	t.Parallel()
	errBoom := errors.New("broker refused the message")
	producer, client := newTestAsyncProducer(t)

	failures := make(chan error, 1)
	producer.deliveryError = func(_ context.Context, err error) { failures <- err }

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
	t.Parallel()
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
	t.Parallel()
	producer, client := newTestAsyncProducer(t)

	const messages = 3
	var seen []int64
	results := make(chan struct{}, messages)
	producer.deliverySuccess = func(_ context.Context, info DeliveryResult) {
		seen = append(seen, info.Offset)
		results <- struct{}{}
	}
	for range messages {
		client.ExpectInputAndSucceed()
	}

	for range messages {
		if err := producer.Produce(context.Background(), nil, &asyncTestPayload{Hello: "world"}); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	}

	producer.Close(context.Background())

	// Close returns only after the drain goroutine finished, so every result
	// must already have been forwarded.
	for range messages {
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

//nolint:gocognit // the backpressure scenario must drive queueing, callbacks and draining in one flow
func TestAsyncProducerBackpressureRespectsContextsAndDrains(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		config := sarama.NewConfig()
		config.ChannelBufferSize = 1
		config.Producer.Return.Successes = true
		config.Producer.Return.Errors = true

		client := mocks.NewAsyncProducer(t, config)
		producer := &AsyncProducer[asyncTestPayload]{client: client, topic: "test-topic"}
		producer.drainWG.Add(1)
		go producer.drainResults(context.Background())

		const acceptedMessages = 4
		callbackStarted := make(chan struct{})
		releaseCallback := make(chan struct{})
		thirdMessageProcessed := make(chan struct{})
		delivered := make(chan DeliveryResult, acceptedMessages)
		t.Cleanup(func() {
			select {
			case <-releaseCallback:
			default:
				close(releaseCallback)
			}
			shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), time.Second)
			defer cancelShutdown()
			producer.Close(shutdownCtx)
		})
		producer.deliverySuccess = func(_ context.Context, info DeliveryResult) {
			delivered <- info
			if info.Offset == 1 {
				close(callbackStarted)
				<-releaseCallback
			}
		}

		for i := range acceptedMessages {
			if i == 2 {
				client.ExpectInputWithMessageCheckerFunctionAndSucceed(func(*sarama.ProducerMessage) error {
					close(thirdMessageProcessed)
					return nil
				})
			} else {
				client.ExpectInputAndSucceed()
			}
		}

		produce := func() error {
			return producer.Produce(context.Background(), nil, &asyncTestPayload{Hello: "world"})
		}
		if err := produce(); err != nil {
			t.Fatalf("first produce: %v", err)
		}
		<-callbackStarted
		if err := produce(); err != nil {
			t.Fatalf("second produce: %v", err)
		}
		if err := produce(); err != nil {
			t.Fatalf("third produce: %v", err)
		}
		<-thirdMessageProcessed
		if err := produce(); err != nil {
			t.Fatalf("fourth produce: %v", err)
		}

		produceCtx, cancelProduce := context.WithTimeout(context.Background(), time.Second)
		defer cancelProduce()
		produceDone := make(chan error, 1)
		go func() {
			produceDone <- producer.Produce(produceCtx, nil, &asyncTestPayload{Hello: "blocked"})
		}()
		synctest.Wait()
		synctest.Sleep(time.Second)
		if err := <-produceDone; !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("blocked Produce error = %v, want context deadline exceeded", err)
		}

		closeDone := make(chan struct{})
		closeCtx, cancelClose := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancelClose()
		go func() {
			producer.Close(closeCtx)
			close(closeDone)
		}()
		synctest.Wait()
		select {
		case <-closeDone:
			t.Fatal("Close returned before its deadline while the callback was blocked")
		default:
		}
		synctest.Sleep(2 * time.Second)
		select {
		case <-closeDone:
		default:
			t.Fatal("Close did not return after its context deadline")
		}

		close(releaseCallback)
		shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), time.Second)
		defer cancelShutdown()
		select {
		case <-producer.closeDone:
		case <-shutdownCtx.Done():
			t.Fatal("background shutdown did not finish after releasing the callback")
		}
		if got := len(delivered); got != acceptedMessages {
			t.Fatalf("got %d delivery callbacks for %d accepted messages", got, acceptedMessages)
		}
	})
}

func TestAsyncClosePreservesCallbacksWithSaramaProducer(t *testing.T) {
	t.Parallel()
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
	leader.Returns(response)

	config := sarama.NewConfig()
	config.ApiVersionsRequest = false
	config.Producer.Return.Successes = true
	client, err := sarama.NewAsyncProducer([]string{seedBroker.Addr()}, config)
	if err != nil {
		t.Fatalf("failed to create Sarama producer: %v", err)
	}
	tracked := &notifyingAsyncProducer{AsyncProducer: client, shutdownStarted: make(chan struct{})}
	callbackStarted := make(chan struct{})
	releaseCallback := make(chan struct{})
	defer func() {
		select {
		case <-releaseCallback:
		default:
			close(releaseCallback)
		}
	}()
	var callbacks int
	producer := &AsyncProducer[asyncTestPayload]{client: tracked, topic: "test-topic"}
	producer.deliverySuccess = func(_ context.Context, _ DeliveryResult) {
		callbacks++
		if callbacks == 1 {
			close(callbackStarted)
			<-releaseCallback
		}
	}
	producer.drainWG.Add(1)
	go producer.drainResults(context.Background())

	if produceErr := producer.Produce(context.Background(), nil, &asyncTestPayload{Hello: "first"}); produceErr != nil {
		t.Fatal(produceErr)
	}
	select {
	case <-callbackStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("first callback did not start")
	}
	if produceErr := producer.Produce(
		context.Background(),
		nil,
		&asyncTestPayload{Hello: "second"},
	); produceErr != nil {
		t.Fatal(produceErr)
	}
	closeDone := make(chan struct{})
	go func() {
		producer.Close(context.Background())
		close(closeDone)
	}()
	select {
	case <-tracked.shutdownStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("producer shutdown did not progress")
	}
	close(releaseCallback)
	select {
	case <-closeDone:
	case <-time.After(5 * time.Second):
		t.Fatal("producer shutdown did not finish")
	}
	if callbacks != 2 {
		t.Fatalf("expected both delivery callbacks during shutdown, got %d", callbacks)
	}
}

func TestAsyncCloseFromDeliveryCallbackDoesNotDeadlock(t *testing.T) {
	t.Parallel()
	producer, client := newTestAsyncProducer(t)
	callbackReturned := make(chan struct{})
	producer.deliverySuccess = func(ctx context.Context, _ DeliveryResult) {
		producer.Close(ctx)
		close(callbackReturned)
	}
	client.ExpectInputAndSucceed()
	if err := producer.Produce(context.Background(), nil, &asyncTestPayload{Hello: "world"}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	select {
	case <-callbackReturned:
	case <-time.After(5 * time.Second):
		t.Fatal("Close called from the delivery callback deadlocked")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	producer.Close(ctx)
}

func TestAsyncCloseHonorsContextAndCanBeRepeated(t *testing.T) {
	t.Parallel()
	client := &blockingCloseAsyncProducer{
		closeStarted: make(chan struct{}),
		releaseClose: make(chan struct{}),
		successes:    make(chan *sarama.ProducerMessage),
		failures:     make(chan *sarama.ProducerError),
	}
	producer := &AsyncProducer[asyncTestPayload]{client: client}
	producer.drainWG.Add(1)
	go producer.drainResults(context.Background())

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	producer.Close(ctx)
	<-client.closeStarted
	if client.closeCalls != 1 {
		t.Fatalf("expected close to start once, got %d calls", client.closeCalls)
	}

	close(client.releaseClose)
	producer.Close(context.Background())
	if client.closeCalls != 1 {
		t.Errorf("expected repeated Close to reuse the original shutdown, got %d calls", client.closeCalls)
	}
}

func TestAsyncProduceReturnsOnMarshalError(t *testing.T) {
	t.Parallel()
	producer := &AsyncProducer[unmarshalablePayload]{
		client: &blockedInputProducer{input: make(chan *sarama.ProducerMessage)},
		topic:  "test-topic",
	}

	err := producer.Produce(context.Background(), nil, &unmarshalablePayload{Channel: make(chan int)})
	if _, ok := errors.AsType[*json.UnsupportedTypeError](err); !ok {
		t.Fatalf("expected a json.UnsupportedTypeError, got %v", err)
	}
}

func TestAsyncProduceReturnsOnCanceledContext(t *testing.T) {
	t.Parallel()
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

func TestAsyncCloseUnblocksEnqueueAndRejectsLateProduce(t *testing.T) {
	t.Parallel()
	client := &lifecycleTestAsyncProducer{
		input:          make(chan *sarama.ProducerMessage),
		inputRequested: make(chan struct{}, 1),
		successes:      make(chan *sarama.ProducerMessage),
		failures:       make(chan *sarama.ProducerError),
		closeStarted:   make(chan struct{}),
	}
	producer := &AsyncProducer[asyncTestPayload]{client: client, topic: "test-topic"}
	producer.drainWG.Add(1)
	go producer.drainResults(context.Background())

	produceResult := make(chan error, 1)
	go func() {
		produceResult <- producer.Produce(context.Background(), nil, &asyncTestPayload{Hello: "blocked"})
	}()
	select {
	case <-client.inputRequested:
	case <-time.After(5 * time.Second):
		t.Fatal("produce did not reach the blocked input")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	producer.Close(ctx)
	if ctx.Err() != nil {
		t.Fatalf("producer did not close: %v", ctx.Err())
	}
	if err := <-produceResult; !errors.Is(err, ErrProducerClosed) {
		t.Fatalf("expected blocked produce to stop during close, got %v", err)
	}
	if err := producer.Produce(
		context.Background(),
		nil,
		&asyncTestPayload{Hello: "late"},
	); !errors.Is(
		err,
		ErrProducerClosed,
	) {
		t.Fatalf("expected late produce to be rejected, got %v", err)
	}
	select {
	case <-client.closeStarted:
	default:
		t.Fatal("expected Sarama shutdown to start")
	}
}
