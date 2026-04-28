package provider

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/razedwell/crypto-stream-engine/internal/domain"
)

const (
	defaultReconnectDelay = time.Second
	maxReconnectDelay     = 30 * time.Second
)

// Stream manages a shared WebSocket connection lifecycle.
type Stream struct {
	name   string
	url    string
	conn   *websocket.Conn
	mu     sync.RWMutex
	parent context.Context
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

// Connect stores the parent context and opens the initial connection.
func (s *Stream) Connect(parent context.Context) error {
	s.parent = parent
	s.ctx, s.cancel = context.WithCancel(parent)
	return s.dial()
}

func (s *Stream) dial() error {
	conn, _, err := websocket.DefaultDialer.DialContext(s.parent, s.url, nil)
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

// StartResilient subscribes and reads messages, reconnecting with exponential backoff.
func (s *Stream) StartResilient(subscribe func(*Stream) error, handler func([]byte)) {
	go s.runResilient(subscribe, handler)
}

func (s *Stream) runResilient(subscribe func(*Stream) error, handler func([]byte)) {
	backoff := defaultReconnectDelay

	for {
		if s.ctx.Err() != nil {
			return
		}

		if err := subscribe(s); err != nil {
			s.emitError(fmt.Errorf("%s subscribe failed: %w", s.name, err))
		} else {
			s.readUntilError(handler)
		}

		if s.ctx.Err() != nil {
			return
		}

		log.Printf("[%s] connection lost, reconnecting in %s", s.name, backoff)
		if !sleepWithContext(s.ctx, backoff) {
			return
		}

		backoff = nextBackoff(backoff)
		if err := s.reconnect(); err != nil {
			s.emitError(fmt.Errorf("%s reconnect failed: %w", s.name, err))
			continue
		}
		backoff = defaultReconnectDelay
	}
}

func (s *Stream) readUntilError(handler func([]byte)) {
	for {
		if s.ctx.Err() != nil {
			return
		}

		s.mu.RLock()
		conn := s.conn
		s.mu.RUnlock()
		if conn == nil {
			return
		}

		_, message, err := conn.ReadMessage()
		if err != nil {
			if s.ctx.Err() == nil {
				s.emitError(fmt.Errorf("%s read error: %w", s.name, err))
			}
			s.closeConn()
			return
		}

		handler(message)
	}
}

func (s *Stream) reconnect() error {
	s.closeConn()
	return s.dial()
}

func (s *Stream) closeConn() {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.conn == nil {
		return
	}

	_ = s.conn.WriteMessage(
		websocket.CloseMessage,
		websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""),
	)
	_ = s.conn.Close()
	s.conn = nil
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

	if err := s.conn.Close(); err != nil {
		return fmt.Errorf("%s close failed: %w", s.name, err)
	}

	s.conn = nil
	log.Printf("[%s] Connection closed", s.name)
	return nil
}

func nextBackoff(current time.Duration) time.Duration {
	next := current * 2
	if next > maxReconnectDelay {
		return maxReconnectDelay
	}
	return next
}

func sleepWithContext(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
