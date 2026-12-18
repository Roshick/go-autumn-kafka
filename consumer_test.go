package kafka

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/IBM/sarama"
)

// ---------------------------------------------------------------------------
// Fakes for the sarama consumer group API. sarama ships no mocks for these
// types, so they are hand written here.
// ---------------------------------------------------------------------------

// fakeConsumerGroupSession records every call the group handler makes on the
// session.
type fakeConsumerGroupSession struct {
	ctx       context.Context
	ctxCancel context.CancelFunc
	marked    []*sarama.ConsumerMessage
	committed int
	mu        sync.Mutex
}

func newFakeConsumerGroupSession() *fakeConsumerGroupSession {
	ctx, cancel := context.WithCancel(context.Background())
	return &fakeConsumerGroupSession{ctx: ctx, ctxCancel: cancel}
}

func (f *fakeConsumerGroupSession) Claims() map[string][]int32 { return map[string][]int32{} }
func (f *fakeConsumerGroupSession) MemberID() string           { return "member-1" }
func (f *fakeConsumerGroupSession) GenerationID() int32        { return 1 }
func (f *fakeConsumerGroupSession) Commit() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.committed++
}
func (f *fakeConsumerGroupSession) MarkOffset(topic string, partition int32, offset int64, metadata string) {
}
func (f *fakeConsumerGroupSession) ResetOffset(topic string, partition int32, offset int64, metadata string) {
}
func (f *fakeConsumerGroupSession) MarkMessage(msg *sarama.ConsumerMessage, metadata string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.marked = append(f.marked, msg)
}
func (f *fakeConsumerGroupSession) Context() context.Context { return f.ctx }

// markCount returns how many messages have been marked as processed.
func (f *fakeConsumerGroupSession) markCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.marked)
}

// fakeConsumerGroupClaim feeds messages to the group handler.
type fakeConsumerGroupClaim struct {
	messages chan *sarama.ConsumerMessage
	topic    string
}

func newFakeConsumerGroupClaim() *fakeConsumerGroupClaim {
	return &fakeConsumerGroupClaim{
		messages: make(chan *sarama.ConsumerMessage, 10),
		topic:    "test-topic",
	}
}

func (f *fakeConsumerGroupClaim) Topic() string              { return f.topic }
func (f *fakeConsumerGroupClaim) Partition() int32           { return 0 }
func (f *fakeConsumerGroupClaim) InitialOffset() int64       { return 0 }
func (f *fakeConsumerGroupClaim) HighWaterMarkOffset() int64 { return 0 }
func (f *fakeConsumerGroupClaim) Messages() <-chan *sarama.ConsumerMessage {
	return f.messages
}

// fakeConsumerGroup is a sarama.ConsumerGroup double that can be scripted with
// the errors Consume should return.
type fakeConsumerGroup struct {
	mu       sync.Mutex
	results  []error
	calls    int
	topics   []string
	closed   bool
	closeErr error
	panicFn  func()
}

type waitingConsumerGroup struct {
	*fakeConsumerGroup
	started        chan struct{}
	stopped        chan struct{}
	release        chan struct{}
	waitForRelease bool
	mu             sync.Mutex
	closedEarly    bool
}

type claimConsumerGroup struct {
	*fakeConsumerGroup
	claim   *fakeConsumerGroupClaim
	session *fakeConsumerGroupSession
}

func (f *claimConsumerGroup) Consume(ctx context.Context, topics []string, handler sarama.ConsumerGroupHandler) error {
	f.session = &fakeConsumerGroupSession{ctx: ctx}
	claimDone := make(chan error, 1)
	go func() {
		claimDone <- handler.ConsumeClaim(f.session, f.claim)
	}()
	return <-claimDone
}

func (f *waitingConsumerGroup) Consume(ctx context.Context, topics []string, handler sarama.ConsumerGroupHandler) error {
	close(f.started)
	if f.waitForRelease {
		<-f.release
	} else {
		<-ctx.Done()
	}
	close(f.stopped)
	return nil
}

func (f *waitingConsumerGroup) Close() error {
	select {
	case <-f.stopped:
	default:
		f.mu.Lock()
		f.closedEarly = true
		f.mu.Unlock()
	}
	return f.fakeConsumerGroup.Close()
}

func (f *fakeConsumerGroup) Consume(ctx context.Context, topics []string, handler sarama.ConsumerGroupHandler) error {
	f.mu.Lock()
	f.calls++
	f.topics = topics
	var err error
	if len(f.results) > 0 {
		err = f.results[0]
		f.results = f.results[1:]
	}
	f.mu.Unlock()

	if f.panicFn != nil {
		f.panicFn()
	}
	return err
}

func (f *fakeConsumerGroup) Errors() <-chan error                 { return make(chan error) }
func (f *fakeConsumerGroup) Pause(partitions map[string][]int32)  {}
func (f *fakeConsumerGroup) Resume(partitions map[string][]int32) {}
func (f *fakeConsumerGroup) PauseAll()                            {}
func (f *fakeConsumerGroup) ResumeAll()                           {}

func (f *fakeConsumerGroup) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closed = true
	return f.closeErr
}

func (f *fakeConsumerGroup) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

func (f *fakeConsumerGroup) isClosed() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.closed
}

// ---------------------------------------------------------------------------
// ConsumeClaim
// ---------------------------------------------------------------------------

type consumerTestPayload struct {
	Hello string `json:"hello"`
}

func newTestGroupHandler(received func(ctx context.Context, key *string, event *consumerTestPayload, timestamp time.Time) error) *groupHandler[consumerTestPayload] {
	return &groupHandler[consumerTestPayload]{receiveCallback: received}
}

func TestConsumeClaimPassesKeyEventAndTimestampToCallback(t *testing.T) {
	session := newFakeConsumerGroupSession()
	claim := newFakeConsumerGroupClaim()
	handler := newTestGroupHandler(func(ctx context.Context, key *string, event *consumerTestPayload, timestamp time.Time) error {
		if key == nil {
			t.Error("expected a key to be passed to the callback")
		} else if *key != "key-1" {
			t.Errorf("expected key %q, got %q", "key-1", *key)
		}
		if event.Hello != "world" {
			t.Errorf("expected event {world}, got %+v", event)
		}
		if timestamp.IsZero() {
			t.Error("expected a timestamp")
		}
		return nil
	})

	timestamp := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	claim.messages <- &sarama.ConsumerMessage{
		Topic:     "test-topic",
		Key:       []byte("key-1"),
		Value:     []byte(`{"hello":"world"}`),
		Timestamp: timestamp,
	}
	close(claim.messages)

	if err := handler.ConsumeClaim(session, claim); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if session.markCount() != 1 {
		t.Errorf("expected the message to be marked, marked %d times", session.markCount())
	}
}

func TestConsumeClaimPassesNilKeyWhenMessageHasNoKey(t *testing.T) {
	session := newFakeConsumerGroupSession()
	claim := newFakeConsumerGroupClaim()

	called := make(chan struct{})
	handler := newTestGroupHandler(func(ctx context.Context, key *string, event *consumerTestPayload, timestamp time.Time) error {
		if key != nil {
			t.Errorf("expected a nil key, got %q", *key)
		}
		close(called)
		return nil
	})

	claim.messages <- &sarama.ConsumerMessage{
		Topic: "test-topic",
		Value: []byte(`{"hello":"world"}`),
	}
	close(claim.messages)

	if err := handler.ConsumeClaim(session, claim); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	<-called
	if session.markCount() != 1 {
		t.Errorf("expected the message to be marked, marked %d times", session.markCount())
	}
}

func TestConsumeClaimRetriesFailedCallbackBeforeNextMessage(t *testing.T) {
	session := newFakeConsumerGroupSession()
	claim := newFakeConsumerGroupClaim()
	errBoom := errors.New("handler failed")
	var received []string
	callCount := 0

	handler := newTestGroupHandler(func(ctx context.Context, key *string, event *consumerTestPayload, timestamp time.Time) error {
		received = append(received, event.Hello)
		callCount++
		if callCount == 1 {
			return errBoom
		}
		return nil
	})

	claim.messages <- &sarama.ConsumerMessage{
		Topic: "test-topic",
		Value: []byte(`{"hello":"first"}`),
	}
	claim.messages <- &sarama.ConsumerMessage{
		Topic: "test-topic",
		Value: []byte(`{"hello":"second"}`),
	}
	close(claim.messages)

	if err := handler.ConsumeClaim(session, claim); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if callCount != 3 || len(received) != 3 || received[0] != "first" || received[1] != "first" || received[2] != "second" {
		t.Errorf("expected the first message to be retried before the second, got calls=%d events=%v", callCount, received)
	}
	if session.markCount() != 2 {
		t.Errorf("expected both successful messages to be marked, marked %d times", session.markCount())
	}
}

func TestConsumeClaimMalformedMessageDoesNotBlockFollowingMessages(t *testing.T) {
	session := newFakeConsumerGroupSession()
	claim := newFakeConsumerGroupClaim()

	called := false
	handler := newTestGroupHandler(func(ctx context.Context, key *string, event *consumerTestPayload, timestamp time.Time) error {
		called = true
		return nil
	})

	// A string cannot be unmarshalled into a struct.
	claim.messages <- &sarama.ConsumerMessage{
		Topic: "test-topic",
		Value: []byte(`"not an object"`),
	}
	claim.messages <- &sarama.ConsumerMessage{
		Topic: "test-topic",
		Value: []byte(`{"hello":"valid"}`),
	}
	close(claim.messages)

	if err := handler.ConsumeClaim(session, claim); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !called {
		t.Error("the callback must be invoked for the valid message after the malformed message")
	}
	if session.markCount() != 2 {
		t.Errorf("expected the malformed and valid messages to be marked, marked %d times", session.markCount())
	}
}

func TestConsumeClaimStopsRetryingCallbackWhenSessionIsCanceled(t *testing.T) {
	session := newFakeConsumerGroupSession()
	claim := newFakeConsumerGroupClaim()
	callbackCalls := 0
	handler := newTestGroupHandler(func(ctx context.Context, key *string, event *consumerTestPayload, timestamp time.Time) error {
		callbackCalls++
		session.ctxCancel()
		return errors.New("persistent handler failure")
	})
	claim.messages <- &sarama.ConsumerMessage{Topic: "test-topic", Value: []byte(`{"hello":"world"}`)}

	if err := handler.ConsumeClaim(session, claim); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if callbackCalls != 1 {
		t.Errorf("expected one callback attempt before cancellation, got %d", callbackCalls)
	}
	if session.markCount() != 0 {
		t.Errorf("expected failed message to remain unmarked, marked %d times", session.markCount())
	}
}

func TestConsumeClaimSkipsMessagesWithoutValue(t *testing.T) {
	session := newFakeConsumerGroupSession()
	claim := newFakeConsumerGroupClaim()

	handler := newTestGroupHandler(func(ctx context.Context, key *string, event *consumerTestPayload, timestamp time.Time) error {
		t.Error("the callback must not be invoked for a tombstone message")
		return nil
	})

	claim.messages <- &sarama.ConsumerMessage{Topic: "test-topic", Key: []byte("key-1")}
	close(claim.messages)

	if err := handler.ConsumeClaim(session, claim); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if session.markCount() != 0 {
		t.Errorf("expected a tombstone to be left unmarked, marked %d times", session.markCount())
	}
}

func TestConsumeClaimReturnsWhenMessageChannelIsClosed(t *testing.T) {
	session := newFakeConsumerGroupSession()
	claim := newFakeConsumerGroupClaim()
	close(claim.messages)

	handler := newTestGroupHandler(func(ctx context.Context, key *string, event *consumerTestPayload, timestamp time.Time) error {
		return nil
	})

	if err := handler.ConsumeClaim(session, claim); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestConsumeClaimReturnsWhenSessionContextIsDone(t *testing.T) {
	session := newFakeConsumerGroupSession()
	claim := newFakeConsumerGroupClaim()

	handler := newTestGroupHandler(func(ctx context.Context, key *string, event *consumerTestPayload, timestamp time.Time) error {
		return nil
	})

	go func() {
		time.Sleep(20 * time.Millisecond)
		session.ctxCancel()
	}()

	if err := handler.ConsumeClaim(session, claim); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestConsumeClaimProcessesMultipleMessagesInOrder(t *testing.T) {
	session := newFakeConsumerGroupSession()
	claim := newFakeConsumerGroupClaim()

	var received []string
	handler := newTestGroupHandler(func(ctx context.Context, key *string, event *consumerTestPayload, timestamp time.Time) error {
		received = append(received, event.Hello)
		return nil
	})

	claim.messages <- &sarama.ConsumerMessage{Topic: "test-topic", Value: []byte(`{"hello":"one"}`)}
	claim.messages <- &sarama.ConsumerMessage{Topic: "test-topic", Value: []byte(`{"hello":"two"}`)}
	claim.messages <- &sarama.ConsumerMessage{Topic: "test-topic", Value: []byte(`{"hello":"three"}`)}
	close(claim.messages)

	if err := handler.ConsumeClaim(session, claim); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(received) != 3 || received[0] != "one" || received[1] != "two" || received[2] != "three" {
		t.Errorf("expected all three events in order, got %v", received)
	}
	if session.markCount() != 3 {
		t.Errorf("expected 3 marks, got %d", session.markCount())
	}
}

func TestGroupHandlerSetupAndCleanupReturnNil(t *testing.T) {
	session := newFakeConsumerGroupSession()
	handler := newTestGroupHandler(nil)

	if err := handler.Setup(session); err != nil {
		t.Errorf("expected nil, got %v", err)
	}
	if err := handler.Cleanup(session); err != nil {
		t.Errorf("expected nil, got %v", err)
	}
}

// ---------------------------------------------------------------------------
// run
// ---------------------------------------------------------------------------

func TestRunReturnsWhenConsumerGroupIsClosed(t *testing.T) {
	client := &fakeConsumerGroup{results: []error{sarama.ErrClosedConsumerGroup}}
	consumer := &Consumer[consumerTestPayload]{
		client:      client,
		done:        make(chan struct{}),
		topicConfig: TopicConfig{Topic: "test-topic", ConsumerGroup: ptrString("test-group")},
		groupHandler: newTestGroupHandler(func(ctx context.Context, key *string, event *consumerTestPayload, timestamp time.Time) error {
			return nil
		}),
	}

	done := make(chan struct{})
	go func() {
		consumer.run(context.Background())
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("run did not return after ErrClosedConsumerGroup")
	}
	if err := consumer.Wait(context.Background()); !errors.Is(err, sarama.ErrClosedConsumerGroup) {
		t.Errorf("expected Wait to report the terminal consumer group error, got %v", err)
	}
}

func TestRunKeepsConsumingAfterTransientError(t *testing.T) {
	client := &fakeConsumerGroup{results: []error{errors.New("transient broker error")}}
	consumer := &Consumer[consumerTestPayload]{
		client:      client,
		done:        make(chan struct{}),
		topicConfig: TopicConfig{Topic: "test-topic", ConsumerGroup: ptrString("test-group")},
		groupHandler: newTestGroupHandler(func(ctx context.Context, key *string, event *consumerTestPayload, timestamp time.Time) error {
			return nil
		}),
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		consumer.run(ctx)
		close(done)
	}()

	// The loop retries after the transient error; once we see the retry we
	// swap in ErrClosedConsumerGroup so run returns.
	waitForCalls(t, client, 2)
	client.mu.Lock()
	client.results = []error{sarama.ErrClosedConsumerGroup}
	client.mu.Unlock()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("run did not return after the consumer group was closed")
	}
}

func TestRunStopsRetryingWhenContextIsCanceled(t *testing.T) {
	client := &fakeConsumerGroup{results: []error{errors.New("transient broker error")}}
	consumer := &Consumer[consumerTestPayload]{
		client:      client,
		done:        make(chan struct{}),
		topicConfig: TopicConfig{Topic: "test-topic", ConsumerGroup: ptrString("test-group")},
		groupHandler: newTestGroupHandler(func(ctx context.Context, key *string, event *consumerTestPayload, timestamp time.Time) error {
			return nil
		}),
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		consumer.run(ctx)
		close(done)
	}()
	waitForCalls(t, client, 1)
	cancel()

	select {
	case <-done:
	case <-time.After(200 * time.Millisecond):
		t.Fatal("run did not stop promptly after context cancellation")
	}
	if client.callCount() != 1 {
		t.Errorf("expected no retry after cancellation, got %d Consume calls", client.callCount())
	}
}

func TestRunRecoversPanic(t *testing.T) {
	client := &fakeConsumerGroup{panicFn: func() { panic("boom") }}
	consumer := &Consumer[consumerTestPayload]{
		client:      client,
		done:        make(chan struct{}),
		topicConfig: TopicConfig{Topic: "test-topic", ConsumerGroup: ptrString("test-group")},
		groupHandler: newTestGroupHandler(func(ctx context.Context, key *string, event *consumerTestPayload, timestamp time.Time) error {
			return nil
		}),
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		consumer.run(context.Background())
	}()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("run did not return after the consumer group panicked")
	}

	// The panic must not have propagated: if it had, the test process would
	// have crashed inside the goroutine instead of reaching this assertion.
	if client.callCount() < 1 {
		t.Error("expected Consume to have been called before the panic")
	}
	if err := consumer.Wait(context.Background()); err == nil || !strings.Contains(err.Error(), "panic in kafka consumer") {
		t.Errorf("expected Wait to report the panic, got %v", err)
	}
}

func waitForCalls(t *testing.T, client *fakeConsumerGroup, calls int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if client.callCount() >= calls {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("expected Consume to be called at least %d times, got %d", calls, client.callCount())
}

// ---------------------------------------------------------------------------
// CreateConsumer / Close
// ---------------------------------------------------------------------------

func TestCreateConsumerRequiresConsumerGroup(t *testing.T) {
	ctx := context.Background()

	callback := func(ctx context.Context, key *string, event *consumerTestPayload, timestamp time.Time) error {
		return nil
	}

	if _, err := CreateConsumer[consumerTestPayload](ctx, TopicConfig{Topic: "test-topic"}, callback); err == nil {
		t.Error("expected an error when the consumer group is missing")
	}

	empty := ""
	if _, err := CreateConsumer[consumerTestPayload](ctx, TopicConfig{Topic: "test-topic", ConsumerGroup: &empty}, callback); err == nil {
		t.Error("expected an error when the consumer group is empty")
	}
}

func TestCreateConsumerRejectsInvalidInitialOffsetBeforeConnecting(t *testing.T) {
	group := "test-group"
	callback := func(ctx context.Context, key *string, event *consumerTestPayload, timestamp time.Time) error {
		return nil
	}
	topicConfig := TopicConfig{
		Topic:         "test-topic",
		ConsumerGroup: &group,
		InitialOffset: InitialOffset("smallest"),
	}

	_, err := CreateConsumer[consumerTestPayload](context.Background(), topicConfig, callback)
	if err == nil || !strings.Contains(err.Error(), "unsupported initial offset") {
		t.Fatalf("expected an invalid initial offset error before broker connection, got %v", err)
	}

	topicConfig.InitialOffset = InitialOffsetNewest
	_, err = CreateConsumer[consumerTestPayload](context.Background(), topicConfig, callback, WithInitialOffset(InitialOffset("smallest")))
	if err == nil || !strings.Contains(err.Error(), "unsupported initial offset") {
		t.Fatalf("expected an invalid option offset error before broker connection, got %v", err)
	}
}

func TestConsumerCloseCancelsLoopAndWaitsForClientClose(t *testing.T) {
	group := &waitingConsumerGroup{
		fakeConsumerGroup: &fakeConsumerGroup{},
		started:           make(chan struct{}),
		stopped:           make(chan struct{}),
	}
	ctx, cancel := context.WithCancel(context.Background())
	consumer := &Consumer[consumerTestPayload]{client: group, cancel: cancel, done: make(chan struct{})}
	go consumer.run(ctx)
	select {
	case <-group.started:
	case <-time.After(5 * time.Second):
		t.Fatal("consumer loop did not start")
	}

	closeCtx, closeCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer closeCancel()
	var closeWG sync.WaitGroup
	closeWG.Add(2)
	for i := 0; i < 2; i++ {
		go func() {
			defer closeWG.Done()
			consumer.Close(closeCtx)
		}()
	}
	closeWG.Wait()
	if closeCtx.Err() != nil {
		t.Fatalf("consumer did not close in time: %v", closeCtx.Err())
	}

	if !group.fakeConsumerGroup.isClosed() {
		t.Error("expected the underlying consumer group to be closed")
	}
	group.mu.Lock()
	closedEarly := group.closedEarly
	group.mu.Unlock()
	if closedEarly {
		t.Error("underlying consumer group closed before the consume loop unwound")
	}
}

func TestConsumerWaitReturnsClientCloseError(t *testing.T) {
	client := &fakeConsumerGroup{closeErr: errors.New("close failure")}
	ctx, cancel := context.WithCancel(context.Background())
	consumer := &Consumer[consumerTestPayload]{client: client, cancel: cancel, done: make(chan struct{})}
	go consumer.run(ctx)
	cancel()

	waitCtx, waitCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer waitCancel()
	if err := consumer.Wait(waitCtx); err == nil || !strings.Contains(err.Error(), "failed to close kafka consumer") {
		t.Fatalf("expected Wait to report the Sarama close error, got %v", err)
	}
}

func TestConsumerCloseHonorsContextAndWaitsCanBeRetried(t *testing.T) {
	group := &waitingConsumerGroup{
		fakeConsumerGroup: &fakeConsumerGroup{},
		started:           make(chan struct{}),
		stopped:           make(chan struct{}),
		release:           make(chan struct{}),
		waitForRelease:    true,
	}
	ctx, cancel := context.WithCancel(context.Background())
	consumer := &Consumer[consumerTestPayload]{client: group, cancel: cancel, done: make(chan struct{})}
	go consumer.run(ctx)
	select {
	case <-group.started:
	case <-time.After(5 * time.Second):
		t.Fatal("consumer loop did not start")
	}

	closeCtx, closeCancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer closeCancel()
	consumer.Close(closeCtx)
	if closeCtx.Err() == nil {
		t.Fatal("expected Close to return when its context expires")
	}
	if group.fakeConsumerGroup.isClosed() {
		t.Fatal("underlying consumer group closed before the consume loop unwound")
	}

	waitCtx, waitCancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer waitCancel()
	if err := consumer.Wait(waitCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected Wait to honor its context, got %v", err)
	}

	close(group.release)
	waitCtx2, waitCancel2 := context.WithTimeout(context.Background(), 5*time.Second)
	defer waitCancel2()
	if err := consumer.Wait(waitCtx2); err != nil {
		t.Fatalf("expected consumer shutdown to complete after release, got %v", err)
	}
	if !group.fakeConsumerGroup.isClosed() {
		t.Error("expected the underlying consumer group to close after the consume loop unwound")
	}
}

func TestConsumerStopFromCallbackDoesNotDeadlock(t *testing.T) {
	claim := newFakeConsumerGroupClaim()
	claim.messages <- &sarama.ConsumerMessage{Topic: claim.topic, Value: []byte(`{"hello":"stop"}`)}
	group := &claimConsumerGroup{fakeConsumerGroup: &fakeConsumerGroup{}, claim: claim}
	consumer := &Consumer[consumerTestPayload]{client: group, done: make(chan struct{})}
	ctx, cancel := context.WithCancel(context.Background())
	consumer.cancel = cancel
	consumer.topicConfig.Topic = "test-topic"
	consumer.groupHandler = &groupHandler[consumerTestPayload]{receiveCallback: func(ctx context.Context, key *string, event *consumerTestPayload, timestamp time.Time) error {
		consumer.Stop()
		return nil
	}}
	go consumer.run(ctx)

	waitCtx, waitCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer waitCancel()
	if err := consumer.Wait(waitCtx); err != nil {
		t.Fatalf("wait for callback-initiated stop: %v", err)
	}
	if got := group.session.markCount(); got != 1 {
		t.Errorf("expected the successful callback's message to be marked, got %d marks", got)
	}
	if !group.fakeConsumerGroup.isClosed() {
		t.Error("expected the underlying consumer group to close")
	}
}

func TestConsumerCallbackPanicStopsAndReportsError(t *testing.T) {
	for _, stopBeforePanic := range []bool{false, true} {
		name := "panic initiates shutdown"
		if stopBeforePanic {
			name = "panic during shutdown"
		}
		t.Run(name, func(t *testing.T) {
			claim := newFakeConsumerGroupClaim()
			claim.messages <- &sarama.ConsumerMessage{Topic: claim.topic, Value: []byte(`{"hello":"panic"}`)}
			claim.messages <- &sarama.ConsumerMessage{Topic: claim.topic, Value: []byte(`{"hello":"later"}`)}
			group := &claimConsumerGroup{fakeConsumerGroup: &fakeConsumerGroup{}, claim: claim}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			consumer := &Consumer[consumerTestPayload]{client: group, cancel: cancel, done: make(chan struct{}), topicConfig: TopicConfig{Topic: claim.topic}}
			callbackCalls := 0
			consumer.groupHandler = &groupHandler[consumerTestPayload]{
				receiveCallback: func(ctx context.Context, key *string, event *consumerTestPayload, timestamp time.Time) error {
					callbackCalls++
					if stopBeforePanic {
						consumer.Stop()
					}
					panic("callback failure")
				},
				onCallbackPanic: consumer.handleCallbackPanic,
			}
			go consumer.run(ctx)

			waitCtx, waitCancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer waitCancel()
			if err := consumer.Wait(waitCtx); err == nil || !strings.Contains(err.Error(), "panic in kafka receive callback") {
				t.Fatalf("expected Wait to report callback panic, got %v", err)
			}
			if callbackCalls != 1 {
				t.Errorf("expected processing to stop after the panic, got %d callback calls", callbackCalls)
			}
			if got := group.session.markCount(); got != 0 {
				t.Errorf("expected the panicking and following messages to remain unmarked, got %d marks", got)
			}
			if !group.fakeConsumerGroup.isClosed() {
				t.Error("expected the underlying consumer group to close after callback panic")
			}
		})
	}
}
