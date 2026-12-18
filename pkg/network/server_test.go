package network

import (
	"bytes"
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type mockAcceptor struct {
	acceptFn func() (net.Conn, error)
	closed   atomic.Bool
}

func (m *mockAcceptor) Accept() (net.Conn, error) { return m.acceptFn() }
func (m *mockAcceptor) Addr() net.Addr            { return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0} }
func (m *mockAcceptor) Close() error              { m.closed.Store(true); return nil }
func (m *mockAcceptor) Transport() TProtocol      { return TCP }

type noopHandler struct{}

func (noopHandler) OnConnect(*Link)           {}
func (noopHandler) OnMessage(*Link, *Message) {}
func (noopHandler) OnClose(*Link, error)      {}

func TestServer_StartAndIdempotentShutdown(t *testing.T) {
	acceptor, err := NewTCPAcceptor("127.0.0.1:0")
	if err != nil {
		t.Fatalf("NewTCPAcceptor() error: %v", err)
	}

	srv := NewServer(acceptor, noopHandler{}, nil, ServerConfig{MaxConns: 10})

	startErrCh := make(chan error, 1)
	go func() {
		startErrCh <- srv.Start()
	}()

	conn, err := net.DialTimeout("tcp", acceptor.Addr().String(), time.Second)
	if err != nil {
		t.Fatalf("Dial() error: %v", err)
	}
	_ = conn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	if err := srv.Shutdown(ctx); err != nil {
		t.Fatalf("first Shutdown() error: %v", err)
	}
	if err := srv.Shutdown(ctx); err != nil {
		t.Fatalf("second Shutdown() error: %v", err)
	}

	select {
	case err := <-startErrCh:
		if !errors.Is(err, ErrServerClosed) {
			t.Errorf("Start() returned %v, want ErrServerClosed", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Start() did not return after Shutdown()")
	}
}

func TestServer_AcceptBackoffCapsAtCallerLimit(t *testing.T) {
	var attempts atomic.Int32
	mock := &mockAcceptor{
		acceptFn: func() (net.Conn, error) {
			n := attempts.Add(1)
			if n <= 5 {
				return nil, errors.New("temporary EMFILE")
			}
			return nil, net.ErrClosed
		},
	}

	srv := NewServer(mock, noopHandler{}, nil, ServerConfig{})

	start := time.Now()
	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.Start(10 * time.Millisecond)
	}()

	select {
	case err := <-errCh:
		if !errors.Is(err, ErrServerClosed) {
			t.Errorf("Start() = %v, want ErrServerClosed", err)
		}
		elapsed := time.Since(start)
		if elapsed > 400*time.Millisecond {
			t.Errorf("backoff took %v, expected well under 400ms when capped at 10ms", elapsed)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Start() hung on net.ErrClosed instead of returning ErrServerClosed")
	}
}

func TestServer_EndToEndEchoAndMaxConns(t *testing.T) {
	acceptor, err := NewTCPAcceptor("127.0.0.1:0")
	if err != nil {
		t.Fatalf("NewTCPAcceptor() error: %v", err)
	}

	var active atomic.Int32
	var closedCount atomic.Int32
	codec := NewCodec()

	handler := &funcHandler{
		onConnect: func(*Link) { active.Add(1) },
		onMessage: func(l *Link, msg *Message) {
			_ = l.Send(&Message{
				Flag:    msg.Flag,
				Seq:     msg.Seq,
				MsgID:   msg.MsgID,
				Payload: msg.Payload,
			})
		},
		onClose: func(*Link, error) {
			active.Add(-1)
			closedCount.Add(1)
		},
	}

	// 限制最多 2 条并发连接
	srv := NewServer(acceptor, handler, nil, ServerConfig{
		MaxConns: 2,
		LinkCfg:  LinkConfig{Codec: codec},
	})
	go func() { _ = srv.Start() }()

	// 建立 2 条合法连接并做收发验证
	var clients []net.Conn
	for i := range 2 {
		c, err := net.DialTimeout("tcp", acceptor.Addr().String(), time.Second)
		if err != nil {
			t.Fatalf("client %d Dial() error: %v", i, err)
		}
		clients = append(clients, c)
		defer c.Close()

		wantPayload := []byte("echo-hello")
		raw, _ := codec.Encode(nil, &Message{Seq: uint32(i + 1), MsgID: 3001, Payload: wantPayload})
		if _, err := c.Write(raw); err != nil {
			t.Fatalf("client %d Write() error: %v", i, err)
		}
		_ = c.SetReadDeadline(time.Now().Add(time.Second))
		reply, err := codec.Decode(c)
		if err != nil {
			t.Fatalf("client %d Decode() error: %v", i, err)
		}
		if !bytes.Equal(reply.Payload, wantPayload) {
			t.Errorf("client %d reply = %q, want %q", i, reply.Payload, wantPayload)
		}
	}

	// 第 3 条连接超过 MaxConns=2，应被服务端立即关闭
	c3, err := net.DialTimeout("tcp", acceptor.Addr().String(), time.Second)
	if err != nil {
		t.Fatalf("client 3 Dial() error: %v", err)
	}
	defer c3.Close()
	_ = c3.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := codec.Decode(c3); err == nil {
		t.Errorf("expected 3rd connection to be rejected due to MaxConns=2, but Decode succeeded")
	}

	// 优雅停机：应关闭所有 2 条活跃连接并等 OnClose 全部完成
	var shutdownWg sync.WaitGroup
	shutdownWg.Add(1)
	go func() {
		defer shutdownWg.Done()
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := srv.Shutdown(ctx); err != nil {
			t.Errorf("Shutdown() error: %v", err)
		}
	}()
	shutdownWg.Wait()

	if closedCount.Load() != 2 {
		t.Errorf("OnClose count = %d, want 2", closedCount.Load())
	}
	if active.Load() != 0 {
		t.Errorf("active connections after Shutdown = %d, want 0", active.Load())
	}
}
