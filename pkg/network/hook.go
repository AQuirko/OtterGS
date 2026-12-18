package network

type Hooks struct {
	// OnConnect 当连接建立时调用
	OnConnect func(id uint64)
	// OnClose 当连接关闭时调用
	OnClose func(id uint64, err error)
	// OnRecv 当接收到消息时调用
	OnRecv func(id uint64, msgID uint32, size int)
	// OnSendReady 当已经完成了序列化，将要发送消息时调用
	OnSendReady func(id uint64, msgID uint32, size int)
	// OnSend 当发送消息时调用
	OnSendAfter func(id uint64, msgID uint32, size int)
	// OnSendDrop 当发送消息时,管道满了时调用
	OnSendDrop func(id uint64)
}

func (h *Hooks) onConnect(id uint64) {
	if h != nil && h.OnConnect != nil {
		h.OnConnect(id)
	}
}
func (h *Hooks) onClose(id uint64, err error) {
	if h != nil && h.OnClose != nil {
		h.OnClose(id, err)
	}
}
func (h *Hooks) onRecv(id uint64, msgID uint32, size int) {
	if h != nil && h.OnRecv != nil {
		h.OnRecv(id, msgID, size)
	}
}
func (h *Hooks) onSendReady(id uint64, msgID uint32, size int) {
	if h != nil && h.OnSendReady != nil {
		h.OnSendReady(id, msgID, size)
	}
}
func (h *Hooks) onSendAfter(id uint64, msgID uint32, size int) {
	if h != nil && h.OnSendAfter != nil {
		h.OnSendAfter(id, msgID, size)
	}
}
func (h *Hooks) onSendDrop(id uint64) {
	if h != nil && h.OnSendDrop != nil {
		h.OnSendDrop(id)
	}
}
