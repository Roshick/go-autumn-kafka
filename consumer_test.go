//nolint:testpackage // the tests exercise unexported internals of the kafka package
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
func (f *fakeConsumerGroupSession) MarkOffset(_ string, _ int32, _ int64, _ string) {
}
func (f *fakeConsumerGroupSession) ResetOffset(_ string, _ int32, _ int64, _ string) {
}
func (f *fakeConsumerGroupSession) MarkMessage(msg *sarama.ConsumerMessage, _ string) {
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
	messages  chan *sarama.ConsumerMessage
	topic     string
	partition int32
}

func newFakeConsumerGroupClaim() *fakeConsumerGroupClaim {
	return &fakeConsumerGroupClaim{
		messages: make(chan *sarama.ConsumerMessage, 10),
		topic:    "test-topic",
	}
}

func (f *fakeConsumerGroupClaim) Topic() string              { return f.topic }
func (f *fakeConsumerGroupClaim) Partition() int32           { return f.partition }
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

func (f *claimConsumerGroup) Consume(ctx context.Context, _ []string, handler sarama.ConsumerGroupHandler) error {
	f.session = &fakeConsumerGroupSession{ctx: ctx}
	claimDone := make(chan error, 1)
	go func() {
		claimDone <- handler.ConsumeClaim(f.session, f.claim)
	}()
	return <-claimDone
}

func (f *waitingConsumerGroup) Consume(
	ctx context.Context,
	_ []string,
	_ sarama.ConsumerGroupHandler,
) error {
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

func (f *fakeConsumerGroup) Consume(_ context.Context, topics []string, _ sarama.ConsumerGroupHandler) error {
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

func (f *fakeConsumerGroup) Errors() <-chan error        { return make(chan error) }
func (f *fakeConsumerGroup) Pause(_ map[string][]int32)  {}
func (f *fakeConsumerGroup) Resume(_ map[string][]int32) {}
func (f *fakeConsumerGroup) PauseAll()                   {}
func (f *fakeConsumerGroup) ResumeAll()                  {}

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

func newTestGroupHandler(
	received func(ctx context.Context, key *string, event *consumerTestPayload, timestamp time.Time) error,
) *groupHandler[consumerTestPayload] {
	return &groupHandler[consumerTestPayload]{receiveCallback: received}
}

func TestConsumeClaimPassesKeyEventAndTimestampToCallback(t *testing.T) {
	t.Parallel()
	session := newFakeConsumerGroupSession()
	claim := newFakeConsumerGroupClaim()
	handler := newTestGroupHandler(
		func(_ context.Context, key *string, event *consumerTestPayload, timestamp time.Time) error {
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
		},
	)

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
	t.Parallel()
	session := newFakeConsumerGroupSession()
	claim := newFakeConsumerGroupClaim()

	called := make(chan struct{})
	handler := newTestGroupHandler(
		func(_ context.Context, key *string, _ *consumerTestPayload, _ time.Time) error {
			if key != nil {
				t.Errorf("expected a nil key, got %q", *key)
			}
			close(called)
			return nil
		},
	)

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
	t.Parallel()
	session := newFakeConsumerGroupSession()
	claim := newFakeConsumerGroupClaim()
	errBoom := errors.New("handler failed")
	var received []string
	callCount := 0

	handler := newTestGroupHandler(
		func(_ context.Context, _ *string, event *consumerTestPayload, _ time.Time) error {
			received = append(received, event.Hello)
			callCount++
			if callCount == 1 {
				return errBoom
			}
			return nil
		},
	)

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
	if callCount != 3 || len(received) != 3 || received[0] != "first" || received[1] != "first" ||
		received[2] != "second" {
		t.Errorf(
			"expected the first message to be retried before the second, got calls=%d events=%v",
			callCount,
			received,
		)
	}
	if session.markCount() != 2 {
		t.Errorf("expected both successful messages to be marked, marked %d times", session.markCount())
	}
}

func TestCallbackRetryBackoffDoublesToCap(t *testing.T) {
	t.Parallel()
	backoff := callbackRetryInitialBackoff
	want := []time.Duration{
		200 * time.Millisecond,
		400 * time.Millisecond,
		800 * time.Millisecond,
		1600 * time.Millisecond,
		3200 * time.Millisecond,
		callbackRetryMaxBackoff,
		callbackRetryMaxBackoff,
	}
	for i, expected := range want {
		backoff = nextCallbackRetryBackoff(backoff)
		if backoff != expected {
			t.Errorf("retry %d: expected backoff %s, got %s", i+1, expected, backoff)
		}
	}
}

func TestStalledPartitionSnapshotFiltersByAgeAndSorts(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	tracker := newStalledPartitionTracker(func() time.Time { return now })
	consumer := &Consumer[consumerTestPayload]{stalls: tracker}
	olderClaim := &claimIdentity{}
	newerClaim := &claimIdentity{}
	tracker.start(olderClaim, "z-topic", 2)
	olderSince := now

	now = now.Add(4 * time.Second)
	tracker.start(newerClaim, "a-topic", 1)
	newerSince := now
	now = now.Add(2 * time.Second)

	filtered := consumer.StalledPartitions(5 * time.Second)
	if len(filtered) != 1 || filtered[0].Topic != "z-topic" || filtered[0].Partition != 2 ||
		!filtered[0].Since.Equal(olderSince) {
		t.Fatalf("expected only the older stall, got %+v", filtered)
	}

	all := consumer.StalledPartitions(0)
	if len(all) != 2 {
		t.Fatalf("expected both stalls, got %+v", all)
	}
	if all[0].Topic != "a-topic" || all[0].Partition != 1 || !all[0].Since.Equal(newerSince) {
		t.Errorf("expected snapshots sorted by topic and partition, got %+v", all)
	}
	if all[1].Topic != "z-topic" || all[1].Partition != 2 || !all[1].Since.Equal(olderSince) {
		t.Errorf("expected older stall second, got %+v", all)
	}
}

func TestOldClaimCannotClearNewClaimStall(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	tracker := newStalledPartitionTracker(func() time.Time { return now })
	consumer := &Consumer[consumerTestPayload]{stalls: tracker}
	oldClaim := &claimIdentity{}
	newClaim := &claimIdentity{}
	tracker.start(oldClaim, "test-topic", 3)

	now = now.Add(time.Second)
	newSince, _ := tracker.start(newClaim, "test-topic", 3)
	tracker.clearClaim(oldClaim)

	stalled := consumer.StalledPartitions(0)
	if len(stalled) != 1 || stalled[0].Topic != "test-topic" || stalled[0].Partition != 3 ||
		!stalled[0].Since.Equal(newSince) {
		t.Fatalf("expected old claim cleanup to preserve the new claim stall, got %+v", stalled)
	}
}

func TestStalledPartitionClearsAfterCallbackRecovery(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	tracker := newStalledPartitionTracker(func() time.Time { return now })
	consumer := &Consumer[consumerTestPayload]{stalls: tracker}
	session := newFakeConsumerGroupSession()
	claim := newFakeConsumerGroupClaim()
	claim.messages <- &sarama.ConsumerMessage{Topic: claim.topic, Value: []byte(`{"hello":"recover"}`)}
	close(claim.messages)
	retryEntered := make(chan struct{})
	releaseRetry := make(chan struct{})
	attempts := 0
	handler := &groupHandler[consumerTestPayload]{
		stalls: tracker,
		receiveCallback: func(_ context.Context, _ *string, _ *consumerTestPayload, _ time.Time) error {
			attempts++
			if attempts == 1 {
				return errors.New("temporary failure")
			}
			close(retryEntered)
			<-releaseRetry
			return nil
		},
	}
	claimDone := make(chan error, 1)
	go func() { claimDone <- handler.ConsumeClaim(session, claim) }()

	select {
	case <-retryEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("callback was not retried")
	}
	stalled := consumer.StalledPartitions(0)
	if len(stalled) != 1 || stalled[0].Topic != claim.topic || stalled[0].Partition != claim.partition ||
		!stalled[0].Since.Equal(now) {
		t.Fatalf("expected the recovered partition to be visible with its first-failure time, got %+v", stalled)
	}
	now = now.Add(3 * time.Second)
	if got := consumer.StalledPartitions(3 * time.Second); len(got) != 1 {
		t.Errorf("expected the stall at its age threshold, got %+v", got)
	}

	close(releaseRetry)
	select {
	case err := <-claimDone:
		if err != nil {
			t.Fatalf("consume claim: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("claim did not finish after callback recovery")
	}
	if got := consumer.StalledPartitions(0); len(got) != 0 {
		t.Errorf("expected recovery to clear the stall, got %+v", got)
	}
	if session.markCount() != 1 {
		t.Errorf("expected recovered message to be marked, got %d marks", session.markCount())
	}
}

//nolint:gocognit // the stalled-partition scenario needs setup, deliveries and cancellation in one flow
func TestStalledPartitionDoesNotBlockOthersAndClearsOnCancellation(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	tracker := newStalledPartitionTracker(func() time.Time { return now })
	consumer := &Consumer[consumerTestPayload]{stalls: tracker}
	stallSession := newFakeConsumerGroupSession()
	stallClaim := newFakeConsumerGroupClaim()
	stallClaim.partition = 0
	stallClaim.messages <- &sarama.ConsumerMessage{Topic: stallClaim.topic, Partition: stallClaim.partition, Value: []byte(`{"hello":"stalled"}`)}
	firstFailure := make(chan struct{}, 1)
	healthyEvents := make(chan string, 2)
	handler := &groupHandler[consumerTestPayload]{
		stalls: tracker,
		receiveCallback: func(_ context.Context, _ *string, event *consumerTestPayload, _ time.Time) error {
			if event.Hello == "stalled" {
				select {
				case firstFailure <- struct{}{}:
				default:
				}
				return errors.New("partition remains unavailable")
			}
			healthyEvents <- event.Hello
			return nil
		},
	}
	stallDone := make(chan error, 1)
	go func() { stallDone <- handler.ConsumeClaim(stallSession, stallClaim) }()
	select {
	case <-firstFailure:
	case <-time.After(5 * time.Second):
		t.Fatal("stalled callback was not invoked")
	}
	deadline := time.After(5 * time.Second)
	for len(consumer.StalledPartitions(0)) == 0 {
		select {
		case <-deadline:
			t.Fatal("failed callback did not become visible as a stall")
		case <-time.After(time.Millisecond):
		}
	}

	healthySession := newFakeConsumerGroupSession()
	healthyClaim := newFakeConsumerGroupClaim()
	healthyClaim.partition = 1
	healthyClaim.messages <- &sarama.ConsumerMessage{Topic: healthyClaim.topic, Partition: healthyClaim.partition, Value: []byte(`{"hello":"healthy-1"}`)}
	healthyClaim.messages <- &sarama.ConsumerMessage{Topic: healthyClaim.topic, Partition: healthyClaim.partition, Value: []byte(`{"hello":"healthy-2"}`)}
	close(healthyClaim.messages)
	healthyDone := make(chan error, 1)
	go func() { healthyDone <- handler.ConsumeClaim(healthySession, healthyClaim) }()
	select {
	case err := <-healthyDone:
		if err != nil {
			t.Fatalf("healthy consume claim: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("healthy partition was blocked by the stalled partition")
	}
	if first, second := <-healthyEvents, <-healthyEvents; first != "healthy-1" || second != "healthy-2" {
		t.Errorf("expected healthy partition messages in order, got %q then %q", first, second)
	}
	stalled := consumer.StalledPartitions(0)
	if len(stalled) != 1 || stalled[0].Partition != stallClaim.partition {
		t.Fatalf("expected only partition 0 to be stalled, got %+v", stalled)
	}

	stallSession.ctxCancel()
	select {
	case err := <-stallDone:
		if err != nil {
			t.Fatalf("stalled consume claim: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("stalled claim did not stop after cancellation")
	}
	if got := consumer.StalledPartitions(0); len(got) != 0 {
		t.Errorf("expected cancellation to clear the stall, got %+v", got)
	}
	if stallSession.markCount() != 0 {
		t.Errorf("expected the failed message to remain unmarked, got %d marks", stallSession.markCount())
	}
}

func TestConsumeClaimMalformedMessageDoesNotBlockFollowingMessages(t *testing.T) {
	t.Parallel()
	session := newFakeConsumerGroupSession()
	claim := newFakeConsumerGroupClaim()

	called := false
	handler := newTestGroupHandler(
		func(_ context.Context, _ *string, _ *consumerTestPayload, _ time.Time) error {
			called = true
			return nil
		},
	)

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
	t.Parallel()
	session := newFakeConsumerGroupSession()
	claim := newFakeConsumerGroupClaim()
	callbackCalls := 0
	handler := newTestGroupHandler(
		func(_ context.Context, _ *string, _ *consumerTestPayload, _ time.Time) error {
			callbackCalls++
			session.ctxCancel()
			return errors.New("persistent handler failure")
		},
	)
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

func TestConsumeClaimMarksTombstonesWithoutDeliveryOption(t *testing.T) {
	t.Parallel()
	session := newFakeConsumerGroupSession()
	claim := newFakeConsumerGroupClaim()

	handler := newTestGroupHandler(
		func(_ context.Context, _ *string, _ *consumerTestPayload, _ time.Time) error {
			t.Error("the callback must not be invoked for a tombstone message")
			return nil
		},
	)

	claim.messages <- &sarama.ConsumerMessage{Topic: "test-topic", Key: []byte("key-1")}
	close(claim.messages)

	if err := handler.ConsumeClaim(session, claim); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if session.markCount() != 1 {
		t.Errorf(
			"expected a tombstone to be marked without invoking the callback, marked %d times",
			session.markCount(),
		)
	}
}

func TestConsumeClaimReturnsWhenMessageChannelIsClosed(t *testing.T) {
	t.Parallel()
	session := newFakeConsumerGroupSession()
	claim := newFakeConsumerGroupClaim()
	close(claim.messages)

	handler := newTestGroupHandler(
		func(_ context.Context, _ *string, _ *consumerTestPayload, _ time.Time) error {
			return nil
		},
	)

	if err := handler.ConsumeClaim(session, claim); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestConsumeClaimReturnsWhenSessionContextIsDone(t *testing.T) {
	t.Parallel()
	session := newFakeConsumerGroupSession()
	claim := newFakeConsumerGroupClaim()

	handler := newTestGroupHandler(
		func(_ context.Context, _ *string, _ *consumerTestPayload, _ time.Time) error {
			return nil
		},
	)

	go func() {
		time.Sleep(20 * time.Millisecond)
		session.ctxCancel()
	}()

	if err := handler.ConsumeClaim(session, claim); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestConsumeClaimProcessesMultipleMessagesInOrder(t *testing.T) {
	t.Parallel()
	session := newFakeConsumerGroupSession()
	claim := newFakeConsumerGroupClaim()

	var received []string
	handler := newTestGroupHandler(
		func(_ context.Context, _ *string, event *consumerTestPayload, _ time.Time) error {
			received = append(received, event.Hello)
			return nil
		},
	)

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

func TestConsumeClaimMarksTombstoneWithoutInvokingCallback(t *testing.T) {
	t.Parallel()
	session := newFakeConsumerGroupSession()
	claim := newFakeConsumerGroupClaim()
	tombstone := &sarama.ConsumerMessage{
		Topic:     claim.topic,
		Partition: claim.partition,
		Offset:    0,
		Key:       []byte("deleted-key"),
		Value:     nil,
	}
	jsonNull := &sarama.ConsumerMessage{
		Topic:     claim.topic,
		Partition: claim.partition,
		Offset:    1,
		Value:     []byte("null"),
	}
	following := &sarama.ConsumerMessage{
		Topic:     claim.topic,
		Partition: claim.partition,
		Offset:    2,
		Value:     []byte(`{"hello":"following"}`),
	}
	claim.messages <- tombstone
	claim.messages <- jsonNull
	claim.messages <- following
	close(claim.messages)

	var callbackEvents []string
	handler := newTestGroupHandler(
		func(_ context.Context, _ *string, event *consumerTestPayload, _ time.Time) error {
			if event == nil {
				t.Errorf("unexpected callback event: %+v", event)
				return nil
			}
			callbackEvents = append(callbackEvents, event.Hello)
			return nil
		},
	)
	if err := handler.ConsumeClaim(session, claim); err != nil {
		t.Fatalf("consume claim: %v", err)
	}
	if len(callbackEvents) != 2 || callbackEvents[0] != "" || callbackEvents[1] != "following" {
		t.Errorf("expected JSON null then following event callbacks, got %q", callbackEvents)
	}
	if session.markCount() != 3 {
		t.Fatalf(
			"expected the tombstone, JSON null, and following event to be marked, got %d marks",
			session.markCount(),
		)
	}
	if session.marked[0] != tombstone || session.marked[1] != jsonNull || session.marked[2] != following {
		t.Errorf("expected tombstone, JSON null, then following message to be marked")
	}
}

func TestConsumeClaimDeliversTombstonesAndRetriesInOrder(t *testing.T) {
	t.Parallel()
	session := newFakeConsumerGroupSession()
	claim := newFakeConsumerGroupClaim()
	tombstone := &sarama.ConsumerMessage{
		Topic:     claim.topic,
		Partition: claim.partition,
		Offset:    4,
		Key:       []byte("deleted-key"),
		Value:     nil,
	}
	following := &sarama.ConsumerMessage{
		Topic:     claim.topic,
		Partition: claim.partition,
		Offset:    5,
		Value:     []byte(`{"hello":"following"}`),
	}
	claim.messages <- tombstone
	claim.messages <- following
	close(claim.messages)

	var callbackOrder []string
	tombstoneAttempts := 0
	handler := newTestGroupHandler(
		func(_ context.Context, key *string, event *consumerTestPayload, _ time.Time) error {
			if event == nil {
				callbackOrder = append(callbackOrder, "tombstone")
				if key == nil || *key != "deleted-key" {
					t.Errorf("expected tombstone key to be passed, got %v", key)
				}
				tombstoneAttempts++
				if tombstoneAttempts == 1 {
					return errors.New("temporary delete handler failure")
				}
				return nil
			}
			callbackOrder = append(callbackOrder, event.Hello)
			return nil
		},
	)
	handler.deliverTombstones = true
	if err := handler.ConsumeClaim(session, claim); err != nil {
		t.Fatalf("consume claim: %v", err)
	}
	wantOrder := []string{"tombstone", "tombstone", "following"}
	if len(callbackOrder) != len(wantOrder) {
		t.Fatalf("expected callback order %v, got %v", wantOrder, callbackOrder)
	}
	for i, want := range wantOrder {
		if callbackOrder[i] != want {
			t.Errorf("callback order = %v, want %v", callbackOrder, wantOrder)
			break
		}
	}
	if session.markCount() != 2 {
		t.Fatalf("expected recovered tombstone and following event to be marked, got %d marks", session.markCount())
	}
	if session.marked[0] != tombstone || session.marked[1] != following {
		t.Errorf(
			"expected tombstone then following message to be marked, got offsets %d and %d",
			session.marked[0].Offset,
			session.marked[1].Offset,
		)
	}
}

func TestGroupHandlerSetupAndCleanupReturnNil(t *testing.T) {
	t.Parallel()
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
	t.Parallel()
	client := &fakeConsumerGroup{results: []error{sarama.ErrClosedConsumerGroup}}
	consumer := &Consumer[consumerTestPayload]{
		client:      client,
		done:        make(chan struct{}),
		topicConfig: TopicConfig{Topic: "test-topic", ConsumerGroup: new("test-group")},
		groupHandler: newTestGroupHandler(
			func(_ context.Context, _ *string, _ *consumerTestPayload, _ time.Time) error {
				return nil
			},
		),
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
	t.Parallel()
	client := &fakeConsumerGroup{results: []error{errors.New("transient broker error")}}
	consumer := &Consumer[consumerTestPayload]{
		client:      client,
		done:        make(chan struct{}),
		topicConfig: TopicConfig{Topic: "test-topic", ConsumerGroup: new("test-group")},
		groupHandler: newTestGroupHandler(
			func(_ context.Context, _ *string, _ *consumerTestPayload, _ time.Time) error {
				return nil
			},
		),
	}

	ctx := t.Context()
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
	t.Parallel()
	client := &fakeConsumerGroup{results: []error{errors.New("transient broker error")}}
	consumer := &Consumer[consumerTestPayload]{
		client:      client,
		done:        make(chan struct{}),
		topicConfig: TopicConfig{Topic: "test-topic", ConsumerGroup: new("test-group")},
		groupHandler: newTestGroupHandler(
			func(_ context.Context, _ *string, _ *consumerTestPayload, _ time.Time) error {
				return nil
			},
		),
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
	t.Parallel()
	client := &fakeConsumerGroup{panicFn: func() { panic("boom") }}
	consumer := &Consumer[consumerTestPayload]{
		client:      client,
		done:        make(chan struct{}),
		topicConfig: TopicConfig{Topic: "test-topic", ConsumerGroup: new("test-group")},
		groupHandler: newTestGroupHandler(
			func(_ context.Context, _ *string, _ *consumerTestPayload, _ time.Time) error {
				return nil
			},
		),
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
	if err := consumer.Wait(
		context.Background(),
	); err == nil ||
		!strings.Contains(err.Error(), "panic in kafka consumer") {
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
	t.Parallel()
	ctx := context.Background()

	callback := func(_ context.Context, _ *string, _ *consumerTestPayload, _ time.Time) error {
		return nil
	}

	if _, err := CreateConsumer[consumerTestPayload](ctx, TopicConfig{Topic: "test-topic"}, callback); err == nil {
		t.Error("expected an error when the consumer group is missing")
	}

	empty := ""
	if _, err := CreateConsumer[consumerTestPayload](
		ctx,
		TopicConfig{Topic: "test-topic", ConsumerGroup: &empty},
		callback,
	); err == nil {
		t.Error("expected an error when the consumer group is empty")
	}
}

func TestCreateConsumerRejectsInvalidInitialOffsetBeforeConnecting(t *testing.T) {
	t.Parallel()
	group := "test-group"
	callback := func(_ context.Context, _ *string, _ *consumerTestPayload, _ time.Time) error {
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
	_, err = CreateConsumer[consumerTestPayload](
		context.Background(),
		topicConfig,
		callback,
		WithInitialOffset(InitialOffset("smallest")),
	)
	if err == nil || !strings.Contains(err.Error(), "unsupported initial offset") {
		t.Fatalf("expected an invalid option offset error before broker connection, got %v", err)
	}
}

func TestConsumerCloseCancelsLoopAndWaitsForClientClose(t *testing.T) {
	t.Parallel()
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
	for range 2 {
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
	t.Parallel()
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
	t.Parallel()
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
	t.Parallel()
	claim := newFakeConsumerGroupClaim()
	claim.messages <- &sarama.ConsumerMessage{Topic: claim.topic, Value: []byte(`{"hello":"stop"}`)}
	group := &claimConsumerGroup{fakeConsumerGroup: &fakeConsumerGroup{}, claim: claim}
	consumer := &Consumer[consumerTestPayload]{client: group, done: make(chan struct{})}
	ctx, cancel := context.WithCancel(context.Background())
	consumer.cancel = cancel
	consumer.topicConfig.Topic = "test-topic"
	consumer.groupHandler = &groupHandler[consumerTestPayload]{
		receiveCallback: func(_ context.Context, _ *string, _ *consumerTestPayload, _ time.Time) error {
			consumer.Stop()
			return nil
		},
	}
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
	t.Parallel()
	for _, stopBeforePanic := range []bool{false, true} {
		name := "panic initiates shutdown"
		if stopBeforePanic {
			name = "panic during shutdown"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			claim := newFakeConsumerGroupClaim()
			claim.messages <- &sarama.ConsumerMessage{Topic: claim.topic, Value: []byte(`{"hello":"panic"}`)}
			claim.messages <- &sarama.ConsumerMessage{Topic: claim.topic, Value: []byte(`{"hello":"later"}`)}
			group := &claimConsumerGroup{fakeConsumerGroup: &fakeConsumerGroup{}, claim: claim}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			consumer := &Consumer[consumerTestPayload]{
				client:      group,
				cancel:      cancel,
				done:        make(chan struct{}),
				topicConfig: TopicConfig{Topic: claim.topic},
			}
			callbackCalls := 0
			consumer.groupHandler = &groupHandler[consumerTestPayload]{
				receiveCallback: func(_ context.Context, _ *string, _ *consumerTestPayload, _ time.Time) error {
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
			if err := consumer.Wait(
				waitCtx,
			); err == nil ||
				!strings.Contains(err.Error(), "panic in kafka receive callback") {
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
