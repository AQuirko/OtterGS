package network

import "errors"

var (

	// ErrPayloadTooLarge 是一个错误，当消息负载太大时，会返回这个错误
	ErrPayloadTooLarge = errors.New("network: payload is too large")

	// ErrInvalidFrame 是一个错误，当帧长度为0时，会返回这个错误
	ErrInvalidFrame = errors.New("network: invalid frame")

	// ErrServerClosed 是一个错误，当服务器关闭时，会返回这个错误
	ErrServerClosed = errors.New("network: server closed")

	// ErrMaxConnsReached 是一个错误，当连接数达到最大值时，会返回这个错误
	ErrMaxConnsReached = errors.New("network: max conns reached")

	// ErrLinkClosed 是一个错误，当连接关闭时，会返回这个错误
	ErrLinkClosed = errors.New("network: link closed")

	// ErrSendQueueFull 是一个错误，当发送队列满时，会返回这个错误
	ErrSendQueueFull = errors.New("network: send queue full")

	// ErrAuthTimeout 是一个错误，当认证超时时，会返回这个错误
	ErrAuthTimeout = errors.New("network: auth timeout")

	// ErrIdleTimeout 是一个错误，当连接空闲超时时，会返回这个错误
	ErrIdleTimeout = errors.New("network: idle timeout")
)
