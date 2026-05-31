package provider

import (
	"context"
	"fmt"
	"log"
	"sync"

	"github.com/gorilla/websocket"
	"github.com/razedwell/crypto-stream-engine/internal/domain"
)

// Stream manages a shared WebSocket connection lifecycle.
type Stream struct {
	name   string
	url    string
	conn   *websocket.Conn
	mu     sync.RWMutex
	ctx    context.Context
	cancel context.CancelFunc
	tickCh chan *domain.Tick
	errCh  chan error
}

// NewStream creates a reusable WebSocket stream client.
func NewStream(name, url string) *Stream {
	return &Stream{
		name:   name,
		url:    url,
		tickCh: make(chan *domain.Tick, 1000),
		errCh:  make(chan error, 10),
	}
}

func (s *Stream) Name() string {
	return s.name
}

func (s *Stream) Context() context.Context {
	return s.ctx
}

func (s *Stream) Ticks() <-chan *domain.Tick {
	return s.tickCh
}

func (s *Stream) Errors() <-chan error {
	return s.errCh
}

func (s *Stream) TickChannel() chan<- *domain.Tick {
	return s.tickCh
}

// Connect dials the upstream WebSocket endpoint.
func (s *Stream) Connect(parent context.Context) error {
	s.ctx, s.cancel = context.WithCancel(parent)

	conn, _, err := websocket.DefaultDialer.DialContext(parent, s.url, nil)
	if err != nil {
		return fmt.Errorf("%s connect failed: %w", s.name, err)
	}

	s.mu.Lock()
	s.conn = conn
	s.mu.Unlock()

	log.Printf("[%s] Connected to WebSocket", s.name)
	return nil
}

// WriteJSON sends a JSON payload to the upstream connection.
func (s *Stream) WriteJSON(payload any) error {
	s.mu.RLock()
	conn := s.conn
	s.mu.RUnlock()

	if conn == nil {
		return fmt.Errorf("%s connection is not established", s.name)
	}

	return conn.WriteJSON(payload)
}

// StartReading consumes upstream messages until context cancellation.
func (s *Stream) StartReading(handler func([]byte)) {
	go s.readLoop(handler)
}

func (s *Stream) readLoop(handler func([]byte)) {
	for {
		select {
		case <-s.ctx.Done():
			return
		default:
			s.mu.RLock()
			conn := s.conn
			s.mu.RUnlock()

			if conn == nil {
				return
			}

			_, message, err := conn.ReadMessage()
			if err != nil {
				s.emitError(fmt.Errorf("%s read error: %w", s.name, err))
				return
			}

			handler(message)
		}
	}
}

func (s *Stream) emitError(err error) {
	select {
	case s.errCh <- err:
	case <-s.ctx.Done():
	}
}

// Close shuts down the upstream WebSocket connection.
func (s *Stream) Close() error {
	if s.cancel != nil {
		s.cancel()
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.conn == nil {
		return nil
	}

	if err := s.conn.WriteMessage(
		websocket.CloseMessage,
		websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""),
	); err != nil {
		log.Printf("[%s] Error sending close: %v", s.name, err)
	}

	if err := s.conn.Close(); err != nil {
		return fmt.Errorf("%s close failed: %w", s.name, err)
	}

	s.conn = nil
	log.Printf("[%s] Connection closed", s.name)
	return nil
}
