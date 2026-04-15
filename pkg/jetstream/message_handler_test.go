package jetstream

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/ThreeDotsLabs/watermill"
	"github.com/ThreeDotsLabs/watermill/message"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// stubMsg implements jetstream.Msg for unit testing handleMsg.
type stubMsg struct {
	data    []byte
	subject string
	headers nats.Header
	acked   bool
	nacked  bool
	mu      sync.Mutex
}

func (m *stubMsg) Data() []byte                              { return m.data }
func (m *stubMsg) Subject() string                           { return m.subject }
func (m *stubMsg) Headers() nats.Header                      { return m.headers }
func (m *stubMsg) Reply() string                             { return "" }
func (m *stubMsg) Term() error                               { return nil }
func (m *stubMsg) TermWithReason(string) error               { return nil }
func (m *stubMsg) InProgress() error                         { return nil }
func (m *stubMsg) Metadata() (*jetstream.MsgMetadata, error) { return &jetstream.MsgMetadata{}, nil }
func (m *stubMsg) DoubleAck(context.Context) error           { m.markAcked(); return nil }
func (m *stubMsg) Ack() error                                { m.markAcked(); return nil }
func (m *stubMsg) Nak() error                                { m.markNacked(); return nil }
func (m *stubMsg) NakWithDelay(time.Duration) error          { m.markNacked(); return nil }

func (m *stubMsg) markAcked() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.acked = true
}

func (m *stubMsg) markNacked() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.nacked = true
}

func (m *stubMsg) wasAcked() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.acked
}

// stubUnmarshaler returns a Watermill message with a generated UUID.
type stubUnmarshaler struct{}

func (stubUnmarshaler) Unmarshal(msg jetstream.Msg) (*message.Message, error) {
	return message.NewMessage(watermill.NewUUID(), msg.Data()), nil
}

func newTestSubscriber(ackWait time.Duration) *Subscriber {
	return &Subscriber{
		closing:     make(chan struct{}),
		logger:      watermill.NewStdLogger(false, false),
		ackWait:     ackWait,
		subsLock:    &sync.RWMutex{},
		unmarshaler: stubUnmarshaler{},
	}
}

func TestHandleMsg_GracePeriodAllowsAckDuringShutdown(t *testing.T) {
	sub := newTestSubscriber(5 * time.Second)
	msg := &stubMsg{data: []byte("hello"), subject: "test.subject"}
	output := make(chan *message.Message, 1)

	handleDone := make(chan struct{})
	go func() {
		defer close(handleDone)
		sub.handleMsg(context.Background(), msg, output)
	}()

	// Wait for the message to be sent to the output channel.
	var wmMsg *message.Message
	select {
	case wmMsg = <-output:
		require.NotNil(t, wmMsg)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for message on output channel")
	}

	// Signal shutdown — handleMsg enters the grace period instead of returning.
	close(sub.closing)

	// Verify handleMsg hasn't returned yet (it's waiting in the grace period).
	select {
	case <-handleDone:
		t.Fatal("handleMsg returned before handler acked — grace period not working")
	case <-time.After(100 * time.Millisecond):
	}

	// Simulate the router handler acking the message.
	wmMsg.Ack()

	// handleMsg should now complete, and the JetStream message should be acked.
	select {
	case <-handleDone:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for handleMsg to complete after ack")
	}

	assert.True(t, msg.wasAcked(), "JetStream message should have been acked during grace period")
}

func TestHandleMsg_GracePeriodBoundedByAckWaitTimeout(t *testing.T) {
	ackWait := 500 * time.Millisecond
	sub := newTestSubscriber(ackWait)
	msg := &stubMsg{data: []byte("hello"), subject: "test.subject"}
	output := make(chan *message.Message, 1)

	handleDone := make(chan struct{})
	go func() {
		defer close(handleDone)
		sub.handleMsg(context.Background(), msg, output)
	}()

	// Wait for the message to appear on the output channel.
	select {
	case <-output:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for message on output channel")
	}

	// Signal shutdown immediately — handler never acks.
	close(sub.closing)

	// handleMsg should return after ackWait timeout, not hang forever.
	start := time.Now()
	select {
	case <-handleDone:
		elapsed := time.Since(start)
		assert.InDelta(t, ackWait.Seconds(), elapsed.Seconds(), 0.3,
			"grace period should be bounded by ackWait timeout")
	case <-time.After(3 * time.Second):
		t.Fatal("handleMsg did not return after ackWait timeout — grace period unbounded")
	}
}

func TestHandleMsg_WithoutShutdown_AcksNormally(t *testing.T) {
	sub := newTestSubscriber(5 * time.Second)
	msg := &stubMsg{data: []byte("hello"), subject: "test.subject"}
	output := make(chan *message.Message, 1)

	handleDone := make(chan struct{})
	go func() {
		defer close(handleDone)
		sub.handleMsg(context.Background(), msg, output)
	}()

	wmMsg := <-output
	require.NotNil(t, wmMsg)

	wmMsg.Ack()

	select {
	case <-handleDone:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for handleMsg to complete")
	}

	assert.True(t, msg.wasAcked(), "JetStream message should have been acked normally")
}
