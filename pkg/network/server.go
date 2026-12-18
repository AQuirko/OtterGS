package network

import (
	"context"
	"errors"
	"maps"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// DefaultMaxConnections 默认最大连接数
	DefaultMaxConnections = 5000

	MaxRetryDelay time.Duration = 1 * time.Second
)

type ServerConfig struct {
	MaxConns int
	LinkCfg  LinkConfig
}

type Server struct {
	acceptor Acceptor
	handler  Handler
	hooks    *Hooks
	cfg      ServerConfig

	nextID atomic.Uint64
	closed atomic.Bool

	mu    sync.Mutex
	links map[uint64]*Link
	wg    sync.WaitGroup
}

func NewServer(
	acceptor Acceptor,
	handler Handler,
	hooks *Hooks,
	cfg ServerConfig,
) *Server {
	if cfg.MaxConns <= 0 {
		cfg.MaxConns = DefaultMaxConnections
	}
	if cfg.LinkCfg.Codec == nil {
		cfg.LinkCfg.Codec = NewCodec()
	}
	return &Server{
		acceptor: acceptor,
		handler:  handler,
		hooks:    hooks,
		cfg:      cfg,
		nextID:   atomic.Uint64{},
		closed:   atomic.Bool{},
		mu:       sync.Mutex{},
		links:    make(map[uint64]*Link),
		wg:       sync.WaitGroup{},
	}

}

func (s *Server) Start(maxRetryDelay ...time.Duration) error {

	if len(maxRetryDelay) <= 0 {
		maxRetryDelay = []time.Duration{MaxRetryDelay}
	}
	// 指数退避重试参数
	var tempDelay time.Duration
	for {
		conn, err := s.acceptor.Accept()
		if err != nil {
			if s.closed.Load() || errors.Is(err, net.ErrClosed) {
				return ErrServerClosed
			}
			if tempDelay == 0 {
				tempDelay = 5 * time.Millisecond
			} else {
				tempDelay *= 2
			}
			if tempDelay > maxRetryDelay[0] {
				tempDelay = maxRetryDelay[0]
			}
			time.Sleep(tempDelay)
			continue
		}

		tempDelay = 0

		if err := s.handleConnect(conn); err != nil {
			if errors.Is(err, ErrMaxConnsReached) {
				continue
			}
			return err
		}

	}
}

func (s *Server) handleConnect(conn net.Conn) error {

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed.Load() {
		conn.Close()
		return ErrServerClosed
	}

	if len(s.links) >= s.cfg.MaxConns {
		conn.Close()
		return ErrMaxConnsReached
	}

	id := s.nextID.Add(1)

	link := NewLink(
		id, conn, s.cfg.LinkCfg,
		s.handler, s.hooks,
	)

	s.links[id] = link

	s.wg.Go(func() {
		defer link.Close()
		defer s.removeLink(id)
		link.Run()
	})

	return nil
}

func (s *Server) removeLink(id uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.links, id)
}

func (s *Server) Shutdown(ctx context.Context) error {

	closeState := s.closed.Swap(true)
	if closeState {
		return nil
	}
	s.acceptor.Close()
	s.closeLinks()

	done := make(chan struct{})

	go func() {
		s.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
func (s *Server) closeLinks() {

	s.mu.Lock()
	tempLinks := maps.Clone(s.links)
	s.mu.Unlock()

	for _, link := range tempLinks {
		link.Close()
	}
}
