package network

import (
	"bufio"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// DefaultSendQueueSize 默认发送队列大小
	DefaultSendQueueSize = 256
	// DefaultReadBufSize 默认读取缓冲区大小
	DefaultReadBufSize = 4096
	// DefaultWriteBatch 默认写入批大小
	DefaultWriteBatch = 32
)

// Handler 是上层业务（如 Gateway）需要实现的事件回调接口。
type Handler interface {
	OnConnect(link *Link)
	OnMessage(link *Link, msg *Message)
	OnClose(link *Link, err error)
}

// LinkConfig 定义单条连接的超时、队列和编解码配置。
type LinkConfig struct {
	Codec         Codec
	SendQueueSize int

	// AuthTimeout 认证超时
	AuthTimeout time.Duration

	// IdleTimeout 空闲超时
	IdleTimeout time.Duration

	// WriteTimeout 写入超时
	WriteTimeout time.Duration
}

// Link 封装单条客户端连接的读写双协程与生命周期（具体字段下一关填充）。
type Link struct {
	id      uint64
	conn    net.Conn
	reader  *bufio.Reader
	cfg     LinkConfig
	handler Handler
	hooks   *Hooks

	sendCh    chan *Message
	doneCh    chan struct{}
	closeOnce sync.Once

	authed       atomic.Bool
	authDeadline time.Time
}

func NewLink(id uint64, conn net.Conn, cfg LinkConfig, handler Handler, hooks *Hooks) *Link {

	if cfg.Codec == nil {
		cfg.Codec = NewCodec()
	}
	if cfg.SendQueueSize <= 0 {
		cfg.SendQueueSize = DefaultSendQueueSize
	}
	var authDeadline time.Time
	if cfg.AuthTimeout > 0 {
		authDeadline = time.Now().Add(cfg.AuthTimeout)
	}

	return &Link{
		id:           id,
		conn:         conn,
		reader:       bufio.NewReaderSize(conn, DefaultReadBufSize),
		cfg:          cfg,
		handler:      handler,
		hooks:        hooks,
		sendCh:       make(chan *Message, cfg.SendQueueSize),
		doneCh:       make(chan struct{}),
		authed:       atomic.Bool{},
		authDeadline: authDeadline,
	}
}

func (l *Link) ID() uint64 {
	return l.id
}
func (l *Link) RemoteAddr() net.Addr {
	return l.conn.RemoteAddr()
}
func (l *Link) MarkAuthenticated() {
	l.authed.Store(true)
}

func (l *Link) Send(msg *Message) error {
	select {
	case <-l.doneCh:
		return ErrLinkClosed
	default:
	}
	select {
	case <-l.doneCh:
		return ErrLinkClosed
	case l.sendCh <- msg:
		return nil
	default:
		l.hooks.onSendDrop(l.id)
		l.Close()
		return ErrSendQueueFull
	}
}
func (l *Link) Run() {

	l.hooks.onConnect(l.id)
	if l.handler != nil {
		l.handler.OnConnect(l)
	}
	writeDone := make(chan struct{})

	go func() {
		defer close(writeDone)
		l.writeLoop()
	}()
	err := l.readloop()
	l.Close()
	<-writeDone

	l.hooks.onClose(l.id, err)
	if l.handler != nil {
		l.handler.OnClose(l, err)
	}
}

func (l *Link) Close() (err error) {

	l.closeOnce.Do(func() {
		close(l.doneCh)
		err = l.conn.Close()

	})
	return err
}
func (l *Link) readloop() error {
	for {
		select {
		case <-l.doneCh:
			return ErrLinkClosed
		default:
		}
		// 防御性检查，防止缓冲区被充满，无法触发timeout
		if !l.authed.Load() && l.cfg.AuthTimeout > 0 && !time.Now().Before(l.authDeadline) {
			return ErrAuthTimeout
		}
		setDeadline(l)
		msg, err := l.cfg.Codec.Decode(l.reader)
		if err != nil {
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				if !l.authed.Load() && l.cfg.AuthTimeout > 0 {
					return ErrAuthTimeout
				}
				return ErrIdleTimeout
			}
			return err
		}
		l.hooks.onRecv(l.id, msg.MsgID, len(msg.Payload))
		if l.handler != nil {
			l.handler.OnMessage(l, msg)
		}
	}
}

func setDeadline(l *Link) {
	if !l.authed.Load() && l.cfg.AuthTimeout > 0 {
		l.conn.SetReadDeadline(l.authDeadline)
		return
	}
	if l.cfg.IdleTimeout > 0 {
		l.conn.SetReadDeadline(time.Now().Add(l.cfg.IdleTimeout))
	} else {
		l.conn.SetReadDeadline(time.Time{})
	}
}

func (l *Link) writeLoop() {
	buf := make([]byte, 512)
	var err error
	msgs := make([]struct {
		id    uint64
		msgID uint32
		size  int
	}, 0, DefaultWriteBatch)

	for {
		select {
		case <-l.doneCh:
			return
		case msg := <-l.sendCh:
			msgs = msgs[:0]

			buf = buf[:0]
			buf, err = l.cfg.Codec.Encode(buf, msg)
			if err != nil {
				l.Close()
				return
			}
			l.hooks.onSendReady(l.id, msg.MsgID, len(msg.Payload))

			msgs = append(msgs, struct {
				id    uint64
				msgID uint32
				size  int
			}{id: l.id, msgID: msg.MsgID, size: len(msg.Payload)})

		BatchWrite:
			for range DefaultWriteBatch - 1 {
				select {
				case <-l.doneCh:
					return
				case msg = <-l.sendCh:
					buf, err = l.cfg.Codec.Encode(buf, msg)
					msgs = append(msgs, struct {
						id    uint64
						msgID uint32
						size  int
					}{id: l.id, msgID: msg.MsgID, size: len(msg.Payload)})

					if err != nil {
						l.Close()
						return
					}
					l.hooks.onSendReady(l.id, msg.MsgID, len(msg.Payload))
				default:
					break BatchWrite
				}
			}
			if l.cfg.WriteTimeout > 0 {
				l.conn.SetWriteDeadline(time.Now().Add(l.cfg.WriteTimeout))
			}
			_, err = l.conn.Write(buf)
			if err != nil {
				l.Close()
				return
			}
			for _, msg := range msgs {
				l.hooks.onSendAfter(l.id, msg.msgID, msg.size)
			}
		}
	}
}
