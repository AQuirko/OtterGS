package network

import (
	"bytes"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type funcHandler struct {
	onConnect func(*Link)
	onMessage func(*Link, *Message)
	onClose   func(*Link, error)
}

func (f *funcHandler) OnConnect(l *Link) {
	if f.onConnect != nil {
		f.onConnect(l)
	}
}

func (f *funcHandler) OnMessage(l *Link, msg *Message) {
	if f.onMessage != nil {
		f.onMessage(l, msg)
	}
}

func (f *funcHandler) OnClose(l *Link, err error) {
	if f.onClose != nil {
		f.onClose(l, err)
	}
}

func TestLink_RoundTripAndHooksCount(t *testing.T) {
	serverConn, clientConn := net.Pipe()
	defer clientConn.Close()

	codec := NewCodec()
	var (
		connectCount   atomic.Int32
		closeCount     atomic.Int32
		recvCount      atomic.Int32
		sendReadyCount atomic.Int32
		sendAfterCount atomic.Int32
	)
	done := make(chan struct{})

	hooks := &Hooks{
		OnConnect:   func(uint64) { connectCount.Add(1) },
		OnClose:     func(uint64, error) { closeCount.Add(1) },
		OnRecv:      func(uint64, uint32, int) { recvCount.Add(1) },
		OnSendReady: func(uint64, uint32, int) { sendReadyCount.Add(1) },
		OnSendAfter: func(uint64, uint32, int) { sendAfterCount.Add(1) },
	}

	const totalMsgs = 10
	handler := &funcHandler{
		onMessage: func(l *Link, msg *Message) {
			// 每收到一条回写两条，制造队列积压以触发 writeLoop 批量聚合
			_ = l.Send(&Message{Seq: msg.Seq, MsgID: msg.MsgID + 1, Payload: msg.Payload})
			_ = l.Send(&Message{Seq: msg.Seq, MsgID: msg.MsgID + 2, Payload: msg.Payload})
		},
		onClose: func(*Link, error) {
			close(done)
		},
	}

	link := NewLink(42, serverConn, LinkConfig{Codec: codec}, handler, hooks)
	if link.ID() != 42 {
		t.Fatalf("ID() = %d, want 42", link.ID())
	}

	go link.Run()

	// 并发从 clientConn 读出服务端回写的 2*totalMsgs 条消息，避免 net.Pipe 无缓冲阻塞
	readErrCh := make(chan error, 1)
	go func() {
		for range totalMsgs * 2 {
			if _, err := codec.Decode(clientConn); err != nil {
				readErrCh <- err
				return
			}
		}
		readErrCh <- nil
	}()

	for i := range totalMsgs {
		encoded, err := codec.Encode(nil, &Message{
			Seq:     uint32(i + 1),
			MsgID:   3000,
			Payload: []byte("hello"),
		})
		if err != nil {
			t.Fatalf("Encode() error: %v", err)
		}
		if _, err := clientConn.Write(encoded); err != nil {
			t.Fatalf("clientConn.Write() error: %v", err)
		}
	}

	select {
	case err := <-readErrCh:
		if err != nil {
			t.Fatalf("client read error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for replies")
	}

	_ = clientConn.Close()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for link OnClose")
	}

	if connectCount.Load() != 1 {
		t.Errorf("OnConnect count = %d, want 1", connectCount.Load())
	}
	if closeCount.Load() != 1 {
		t.Errorf("OnClose count = %d, want 1", closeCount.Load())
	}
	if recvCount.Load() != totalMsgs {
		t.Errorf("OnRecv count = %d, want %d", recvCount.Load(), totalMsgs)
	}
	if sendReadyCount.Load() != totalMsgs*2 {
		t.Errorf("OnSendReady count = %d, want %d", sendReadyCount.Load(), totalMsgs*2)
	}
	if sendAfterCount.Load() != sendReadyCount.Load() {
		t.Errorf("OnSendAfter count = %d, want %d (matches OnSendReady, check batch append to msgs!)",
			sendAfterCount.Load(), sendReadyCount.Load())
	}
}

func TestLink_ConcurrentSendAndCloseNoPanic(t *testing.T) {
	serverConn, clientConn := net.Pipe()
	defer clientConn.Close()

	// 持续消费 clientConn 避免早期写阻塞
	go func() {
		buf := make([]byte, 4096)
		for {
			if _, err := clientConn.Read(buf); err != nil {
				return
			}
		}
	}()

	link := NewLink(1, serverConn, LinkConfig{SendQueueSize: 64}, nil, nil)
	runDone := make(chan struct{})
	go func() {
		defer close(runDone)
		link.Run()
	}()

	var wg sync.WaitGroup
	for g := range 20 {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := range 100 {
				err := link.Send(&Message{
					Seq:     uint32(worker*100 + i),
					MsgID:   1001,
					Payload: []byte("stress"),
				})
				if err != nil && !errors.Is(err, ErrLinkClosed) && !errors.Is(err, ErrSendQueueFull) {
					t.Errorf("unexpected Send error: %v", err)
				}
			}
		}(g)
	}

	// 并发多次 Close，验证幂等且绝不触发 send on closed channel panic
	time.Sleep(5 * time.Millisecond)
	_ = link.Close()
	_ = link.Close()

	wg.Wait()
	select {
	case <-runDone:
	case <-time.After(2 * time.Second):
		t.Fatal("Run() did not exit after Close()")
	}
}

func TestLink_SlowClientBackpressure(t *testing.T) {
	// net.Pipe() 是同步无缓冲的：clientConn 不读时，writeLoop 会阻塞在 conn.Write 上，
	// 从而稳定触发 sendCh 队列满背压！
	serverConn, clientConn := net.Pipe()
	defer clientConn.Close()

	var dropCount atomic.Int32
	closed := make(chan struct{})

	hooks := &Hooks{
		OnSendDrop: func(uint64) { dropCount.Add(1) },
	}
	handler := &funcHandler{
		onClose: func(*Link, error) { close(closed) },
	}

	link := NewLink(7, serverConn, LinkConfig{SendQueueSize: 4}, handler, hooks)
	go link.Run()

	// 给 writeLoop 一点时间启动
	time.Sleep(10 * time.Millisecond)

	var gotQueueFull bool
	for i := range 32 {
		err := link.Send(&Message{Seq: uint32(i), MsgID: 3001, Payload: []byte("broadcast")})
		if errors.Is(err, ErrSendQueueFull) {
			gotQueueFull = true
			break
		}
	}

	if !gotQueueFull {
		t.Fatal("expected ErrSendQueueFull for unresponsive slow client")
	}
	if dropCount.Load() < 1 {
		t.Errorf("OnSendDrop count = %d, want >= 1", dropCount.Load())
	}

	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		t.Fatal("slow client link was not closed after queue full")
	}
}

func TestLink_AuthTimeoutAbsoluteNotExtendedByHeartbeats(t *testing.T) {
	serverConn, clientConn := net.Pipe()
	defer clientConn.Close()

	codec := NewCodec()
	closeErrCh := make(chan error, 1)

	// 业务层故意不调用 MarkAuthenticated，验证即使一直发心跳也会在 AuthTimeout 到点被踢
	handler := &funcHandler{
		onClose: func(_ *Link, err error) {
			closeErrCh <- err
		},
	}

	link := NewLink(10, serverConn, LinkConfig{
		Codec:       codec,
		AuthTimeout: 80 * time.Millisecond,
		IdleTimeout: 500 * time.Millisecond,
	}, handler, nil)

	start := time.Now()
	go link.Run()

	// 每 20ms 发一个心跳包企图续命
	hb, _ := codec.Encode(nil, &Message{Flag: FlagHealth, Seq: 1, MsgID: 1001})
	stopSend := make(chan struct{})
	go func() {
		ticker := time.NewTicker(20 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stopSend:
				return
			case <-ticker.C:
				_, _ = clientConn.Write(hb)
			}
		}
	}()
	defer close(stopSend)

	select {
	case err := <-closeErrCh:
		if !errors.Is(err, ErrAuthTimeout) {
			t.Errorf("OnClose err = %v, want ErrAuthTimeout", err)
		}
		if elapsed := time.Since(start); elapsed > 300*time.Millisecond {
			t.Errorf("auth timeout took %v, looks like heartbeats extended it", elapsed)
		}
	case <-time.After(1 * time.Second):
		t.Fatal("timed out waiting for ErrAuthTimeout")
	}
}

func TestLink_AuthThenSlidingIdleTimeout(t *testing.T) {
	serverConn, clientConn := net.Pipe()
	defer clientConn.Close()

	codec := NewCodec()
	closeErrCh := make(chan error, 1)

	handler := &funcHandler{
		onMessage: func(l *Link, msg *Message) {
			if msg.MsgID == 1002 {
				l.MarkAuthenticated()
			}
		},
		onClose: func(_ *Link, err error) {
			closeErrCh <- err
		},
	}

	link := NewLink(11, serverConn, LinkConfig{
		Codec:       codec,
		AuthTimeout: 80 * time.Millisecond,
		IdleTimeout: 80 * time.Millisecond,
	}, handler, nil)

	go link.Run()

	// 1. 立即发送认证包 -> MarkAuthenticated()
	authPkg, _ := codec.Encode(nil, &Message{Seq: 1, MsgID: 1002, Payload: []byte("token")})
	if _, err := clientConn.Write(authPkg); err != nil {
		t.Fatalf("write auth pkg error: %v", err)
	}

	// 2. 认证后每隔 40ms 发 3 个包（总时长 120ms > 80ms），验证滑动超时被续命
	pingPkg, _ := codec.Encode(nil, &Message{Seq: 2, MsgID: 1001, Payload: []byte("ping")})
	for range 3 {
		time.Sleep(40 * time.Millisecond)
		if _, err := clientConn.Write(pingPkg); err != nil {
			t.Fatalf("write ping pkg error (sliding timeout failed to extend?): %v", err)
		}
	}

	// 3. 停止发送，等待超过 IdleTimeout(80ms)，应触发 ErrIdleTimeout
	select {
	case err := <-closeErrCh:
		if !errors.Is(err, ErrIdleTimeout) {
			t.Errorf("OnClose err = %v, want ErrIdleTimeout", err)
		}
	case <-time.After(1 * time.Second):
		t.Fatal("timed out waiting for ErrIdleTimeout")
	}
}

func TestLink_NoAuthTimeoutStillHonorsIdleTimeout(t *testing.T) {
	serverConn, clientConn := net.Pipe()
	defer clientConn.Close()

	closeErrCh := make(chan error, 1)
	handler := &funcHandler{
		onClose: func(_ *Link, err error) {
			closeErrCh <- err
		},
	}

	// AuthTimeout=0（不启用认证阶段，例如客户端或免认证连接），IdleTimeout 仍应生效
	link := NewLink(12, serverConn, LinkConfig{
		AuthTimeout: 0,
		IdleTimeout: 60 * time.Millisecond,
	}, handler, nil)

	go link.Run()

	select {
	case err := <-closeErrCh:
		if !errors.Is(err, ErrIdleTimeout) {
			t.Errorf("OnClose err = %v, want ErrIdleTimeout", err)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("IdleTimeout did not fire when AuthTimeout == 0")
	}
}

func TestLink_PayloadOwnershipIsolated(t *testing.T) {
	serverConn, clientConn := net.Pipe()
	defer clientConn.Close()

	codec := NewCodec()
	received := make(chan *Message, 2)
	handler := &funcHandler{
		onMessage: func(_ *Link, msg *Message) {
			received <- msg
		},
	}

	link := NewLink(13, serverConn, LinkConfig{Codec: codec}, handler, nil)
	go link.Run()

	p1, _ := codec.Encode(nil, &Message{Seq: 1, MsgID: 3001, Payload: []byte("first-frame")})
	p2, _ := codec.Encode(nil, &Message{Seq: 2, MsgID: 3002, Payload: []byte("second-frame")})
	// 粘包一次性发出
	_, _ = clientConn.Write(append(p1, p2...))

	m1 := <-received
	m2 := <-received
	// 修改 m1 的 Payload 不应污染 m2
	m1.Payload[0] = 'X'
	if !bytes.Equal(m2.Payload, []byte("second-frame")) {
		t.Errorf("m2.Payload mutated = %q, want %q", m2.Payload, "second-frame")
	}
	_ = clientConn.Close()
}
