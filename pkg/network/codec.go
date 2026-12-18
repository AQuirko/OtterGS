package network

import (
	"encoding/binary"
	"errors"
	"io"
	"slices"
)

const (
	// LengthFieldSize payload长度字段字节数
	LengthFieldSize = 4
	// FlagsFieldSize flags字段字节数
	FlagsFieldSize = 1
	// SeqFieldSize seq字段字节数
	SeqFieldSize = 4
	// MsgIDFieldSize msgID字段字节数
	MsgIDFieldSize = 4
	// HeaderSize 头部字节数
	HeaderSize = LengthFieldSize + FlagsFieldSize + SeqFieldSize + MsgIDFieldSize
	// FrameHeaderSize 帧头部大小
	FrameHeaderSize = FlagsFieldSize + SeqFieldSize + MsgIDFieldSize
	// MaxPayloadSize 最大payload大小
	MaxPayloadSize = 256 * 1024
	// MaxMsgSize 最大消息大小
	MaxMsgSize = MaxPayloadSize + FrameHeaderSize
)

type Flag uint8

const (

	// FlagEncrypted 是否加密
	FlagEncrypted Flag = 1 << iota
	// FlagCompressed 是否压缩
	FlagCompressed
	// FlagHealth 区分心跳检测
	FlagHealth
)

// Has 判断是否包含Flag
//
//	@param target
//	@return bool
func (f Flag) Has(target Flag) bool {
	return f&target != 0
}

type Message struct {
	Flag    Flag
	Seq     uint32
	MsgID   uint32
	Payload []byte
}

type Codec interface {
	Encode(dst []byte, msg *Message) ([]byte, error)
	Decode(r io.Reader) (*Message, error)
}

type Cipher interface {
}

type Compressor interface {
}

type CodecConfig struct {
	Cipher     Cipher
	Compressor Compressor
}

func NewCodec(cfg ...CodecConfig) Codec {
	if len(cfg) == 0 {
		return &defaultCodec{}
	}
	cipher := cfg[0].Cipher
	compressor := cfg[0].Compressor
	return &defaultCodec{
		cipher:     cipher,
		compressor: compressor,
	}
}

type defaultCodec struct {
	cipher     Cipher
	compressor Compressor
}

func (c *defaultCodec) Encode(dst []byte, msg *Message) ([]byte, error) {

	payloadLen := len(msg.Payload)
	if payloadLen > MaxPayloadSize {
		return nil, ErrPayloadTooLarge
	}

	bodyLen := FrameHeaderSize + payloadLen
	totalLen := LengthFieldSize + bodyLen
	dst = slices.Grow(dst, totalLen)

	dst = binary.BigEndian.AppendUint32(dst, uint32(bodyLen))

	dst = append(dst, byte(msg.Flag))
	dst = binary.BigEndian.AppendUint32(dst, msg.Seq)
	dst = binary.BigEndian.AppendUint32(dst, msg.MsgID)

	dst = append(dst, msg.Payload...)

	return dst, nil
}
func (c *defaultCodec) Decode(r io.Reader) (*Message, error) {

	var lenBuf [LengthFieldSize]byte
	if _, err := io.ReadFull(r, lenBuf[:]); err != nil {
		return nil, err
	}
	bodyLen := binary.BigEndian.Uint32(lenBuf[:])
	if bodyLen > MaxMsgSize {
		return nil, ErrPayloadTooLarge
	}
	if bodyLen < FrameHeaderSize {
		return nil, ErrInvalidFrame
	}
	var dataBuf = make([]byte, bodyLen)
	if _, err := io.ReadFull(r, dataBuf[:bodyLen]); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, io.ErrUnexpectedEOF
		}
		return nil, err
	}

	return &Message{
		Flag:    Flag(dataBuf[0]),
		Seq:     binary.BigEndian.Uint32(dataBuf[FlagsFieldSize : SeqFieldSize+FlagsFieldSize]),
		MsgID:   binary.BigEndian.Uint32(dataBuf[FlagsFieldSize+SeqFieldSize : SeqFieldSize+FlagsFieldSize+MsgIDFieldSize]),
		Payload: dataBuf[FlagsFieldSize+SeqFieldSize+MsgIDFieldSize:],
	}, nil
}
