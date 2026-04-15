package jetstream

import (
	"context"
	"time"

	"github.com/ThreeDotsLabs/watermill"
	"github.com/ThreeDotsLabs/watermill/message"
	"github.com/nats-io/nats.go/jetstream"
)

type handleFunc = func(ctx context.Context, msg jetstream.Msg, output chan *message.Message)

// handleMsg provides the core processing logic for a single JetStream message
func (s *Subscriber) handleMsg(ctx context.Context, msg jetstream.Msg, output chan *message.Message) {
	m, err := s.unmarshaler.Unmarshal(msg)
	if err != nil {
		s.logger.Error("cannot unmarshal message", err, nil)
	}

	messageLogFields := watermill.LogFields{
		"ID":              m.UUID,
		"ReceivedSubject": msg.Subject(),
		"Len":             len(msg.Data()),
	}

	s.logger.Info("got msg", messageLogFields)

	ctx, cancelCtx := context.WithCancel(ctx)
	m.SetContext(ctx)
	defer cancelCtx()

	timeout := time.NewTimer(s.ackWait)
	defer timeout.Stop()

	s.subsLock.RLock()
	closed := s.closed
	s.subsLock.RUnlock()
	if closed {
		s.logger.Trace("Closed, message discarded", messageLogFields)
		return
	}

	select {
	case <-s.closing:
		s.logger.Trace("Closing, message discarded", messageLogFields)
		return
	case <-ctx.Done():
		s.logger.Trace("Context cancelled, message discarded", messageLogFields)
		return
	// if this is first can risk 'send on closed channel' errors
	case output <- m:
		s.logger.Trace("Message sent to consumer", messageLogFields)
	}

	select {
	case <-m.Acked():
		s.ackMessage(ctx, msg, messageLogFields)
	case <-m.Nacked():
		s.nakMessage(msg, messageLogFields)
	case <-timeout.C:
		s.logger.Trace("Ack timeout", messageLogFields)
		return
	case <-ctx.Done():
		s.logger.Trace("Context cancelled, message discarded before ack", messageLogFields)
		return
	case <-s.closing:
		// Grace period: the message was already delivered to the router and a handler
		// goroutine may be close to finishing. Instead of discarding immediately (which
		// forces the server-side AckWait to redeliver), we wait for the handler to ack
		// or nack within the remaining ackWait timeout. nc.Drain() in Close() blocks
		// until this callback returns, so the connection stays available for the ack.
		s.logger.Trace("Closing, entering grace period for in-flight handler", messageLogFields)
	}

	// Grace period: only reached when s.closing fired. The ackWait timer is still
	// running, so this blocks at most until the original timeout.
	select {
	case <-m.Acked():
		s.ackMessage(ctx, msg, messageLogFields)
	case <-m.Nacked():
		s.nakMessage(msg, messageLogFields)
	case <-timeout.C:
		s.logger.Trace("Ack timeout during shutdown grace period", messageLogFields)
	case <-ctx.Done():
		s.logger.Trace("Context cancelled during shutdown grace period", messageLogFields)
	}
}

func (s *Subscriber) ackMessage(ctx context.Context, msg jetstream.Msg, logFields watermill.LogFields) {
	var err error
	if s.ackAsync {
		err = msg.Ack()
	} else {
		err = msg.DoubleAck(ctx)
	}

	if err != nil {
		s.logger.Error("Cannot send ack", err, logFields)
		return
	}
	s.logger.Trace("Message Acked", logFields)
}

func (s *Subscriber) nakMessage(msg jetstream.Msg, logFields watermill.LogFields) {
	var nakDelay time.Duration

	if s.nakDelay != nil {
		metadata, err := msg.Metadata()
		if err != nil {
			s.logger.Error("Cannot parse nats message metadata, use nak without delay", err, logFields)
		} else {
			nakDelay = s.nakDelay.WaitTime(metadata.NumDelivered)
			logFields = logFields.Add(watermill.LogFields{
				"delay":    nakDelay.String(),
				"retryNum": metadata.NumDelivered,
			})
		}
	}

	if nakDelay == TermSignal {
		if err := msg.Term(); err != nil {
			s.logger.Error("Cannot send term", err, logFields)
		} else {
			s.logger.Trace("Message Termed via -1 NakDelay calculation", logFields)
		}
		return
	}

	if nakDelay > 0 {
		if err := msg.NakWithDelay(nakDelay); err != nil {
			s.logger.Error("Cannot send nak", err, logFields)
			return
		}
	} else {
		if err := msg.Nak(); err != nil {
			s.logger.Error("Cannot send nak", err, logFields)
			return
		}
	}

	s.logger.Trace("Message Nacked", logFields)
}
