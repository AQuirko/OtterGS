package network

import (
	"errors"
	"io"
	"net"
	"testing"
	"time"
)

func TestTCPAcceptor_ListenAcceptAndClose(t *testing.T) {
	acceptor, err := NewTCPAcceptor("127.0.0.1:0", 15*time.Second)
	if err != nil {
		t.Fatalf("NewTCPAcceptor() error: %v", err)
	}
	defer acceptor.Close()

	if acceptor.Transport() != TCP {
		t.Errorf("Transport() = %v, want %v", acceptor.Transport(), TCP)
	}
	if acceptor.Transport().String() != "tcp" {
		t.Errorf("Transport().String() = %q, want %q", acceptor.Transport().String(), "tcp")
	}

	acceptedCh := make(chan net.Conn, 1)
	errCh := make(chan error, 1)
	go func() {
		conn, err := acceptor.Accept()
		if err != nil {
			errCh <- err
			return
		}
		acceptedCh <- conn
	}()

	client, err := net.DialTimeout("tcp", acceptor.Addr().String(), time.Second)
	if err != nil {
		t.Fatalf("net.DialTimeout() error: %v", err)
	}
	defer client.Close()

	var serverConn net.Conn
	select {
	case serverConn = <-acceptedCh:
		defer serverConn.Close()
	case err := <-errCh:
		t.Fatalf("Accept() error: %v", err)
	case <-time.After(time.Second):
		t.Fatal("Accept() timed out")
	}

	want := []byte("ping-tcp-acceptor")
	if _, err := client.Write(want); err != nil {
		t.Fatalf("client.Write() error: %v", err)
	}

	got := make([]byte, len(want))
	if _, err := io.ReadFull(serverConn, got); err != nil {
		t.Fatalf("io.ReadFull() error: %v", err)
	}
	if string(got) != string(want) {
		t.Errorf("read %q, want %q", got, want)
	}

	// 验证 Close 会立刻打断正在阻塞的 Accept
	acceptAfterClose := make(chan error, 1)
	go func() {
		_, err := acceptor.Accept()
		acceptAfterClose <- err
	}()

	if err := acceptor.Close(); err != nil {
		t.Fatalf("Close() error: %v", err)
	}

	select {
	case err := <-acceptAfterClose:
		if !errors.Is(err, net.ErrClosed) {
			t.Errorf("Accept() after Close() = %v, want net.ErrClosed", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Accept() did not unblock after Close()")
	}
}
