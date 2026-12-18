package network

import (
	"net"
	"time"
)

const (

	// DefaultKeepAlivePeriod 默认心跳周期
	DefaultKeepAlivePeriod = 30 * time.Second
)

type TProtocol uint8

func (tp TProtocol) String() string {
	switch tp {
	case TCP:
		return "tcp"
	default:
		return "unknown"
	}
}

const (
	// TCP 协议
	TCP TProtocol = iota
)

type Acceptor interface {
	// Accept 阻塞等待并返回连接
	Accept() (net.Conn, error)
	// Addr 返回当前监听的地址
	Addr() net.Addr
	// Close 关闭监听，打断正在阻塞的Accept
	Close() error
	// Transport 返回当前使用的协议
	Transport() TProtocol
}

type TCPAcceptor struct {
	listener        net.Listener
	keepAlivePeriod time.Duration
}

func NewTCPAcceptor(addr string, keepAlivePeriod ...time.Duration) (Acceptor, error) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}

	kap := DefaultKeepAlivePeriod

	if len(keepAlivePeriod) != 0 {
		kap = keepAlivePeriod[0]
	}

	return &TCPAcceptor{ln, kap}, nil
}

func (a *TCPAcceptor) Accept() (net.Conn, error) {
	conn, err := a.listener.Accept()
	if err != nil {
		return nil, err
	}

	if tc, ok := conn.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
		if a.keepAlivePeriod > 0 {
			_ = tc.SetKeepAlive(true)
			_ = tc.SetKeepAlivePeriod(a.keepAlivePeriod)
		}
	}

	return conn, nil
}

func (a *TCPAcceptor) Addr() net.Addr {
	return a.listener.Addr()
}

func (a *TCPAcceptor) Close() error {
	return a.listener.Close()
}

func (a *TCPAcceptor) Transport() TProtocol {
	return TCP
}
