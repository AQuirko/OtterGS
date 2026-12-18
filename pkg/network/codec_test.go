package network

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"testing"
	"testing/iotest"
)

func TestDefaultCodec_RoundTrip(t *testing.T) {
	codec := NewCodec()

	tests := []struct {
		name string
		msg  *Message
	}{
		{
			name: "normal message",
			msg: &Message{
				Flag:    FlagEncrypted | FlagCompressed,
				Seq:     42,
				MsgID:   3001,
				Payload: []byte("hello ottergs"),
			},
		},
		{
			name: "empty payload heartbeat",
			msg: &Message{
				Flag:    FlagHealth,
				Seq:     1,
				MsgID:   1001,
				Payload: nil,
			},
		},
		{
			name: "max payload size boundary",
			msg: &Message{
				Flag:    0,
				Seq:     999999,
				MsgID:   5001,
				Payload: bytes.Repeat([]byte("a"), MaxPayloadSize),
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			encoded, err := codec.Encode(nil, tc.msg)
			if err != nil {
				t.Fatalf("Encode() unexpected error: %v", err)
			}

			got, err := codec.Decode(bytes.NewReader(encoded))
			if err != nil {
				t.Fatalf("Decode() unexpected error: %v", err)
			}

			if got.Flag != tc.msg.Flag {
				t.Errorf("Flag = %v, want %v", got.Flag, tc.msg.Flag)
			}
			if got.Seq != tc.msg.Seq {
				t.Errorf("Seq = %d, want %d", got.Seq, tc.msg.Seq)
			}
			if got.MsgID != tc.msg.MsgID {
				t.Errorf("MsgID = %d, want %d", got.MsgID, tc.msg.MsgID)
			}
			if !bytes.Equal(got.Payload, tc.msg.Payload) {
				t.Errorf("Payload len = %d, want %d", len(got.Payload), len(tc.msg.Payload))
			}
		})
	}
}

func TestDefaultCodec_StickyPackets(t *testing.T) {
	codec := NewCodec()
	inputs := []*Message{
		{Flag: FlagHealth, Seq: 1, MsgID: 1001, Payload: nil},
		{Flag: 0, Seq: 2, MsgID: 3001, Payload: []byte("move:x=10,y=20")},
		{Flag: FlagCompressed, Seq: 3, MsgID: 6001, Payload: []byte("chat:hello world")},
	}

	var buf bytes.Buffer
	for _, msg := range inputs {
		encoded, err := codec.Encode(nil, msg)
		if err != nil {
			t.Fatalf("Encode(seq=%d) error: %v", msg.Seq, err)
		}
		buf.Write(encoded)
	}

	for i, want := range inputs {
		got, err := codec.Decode(&buf)
		if err != nil {
			t.Fatalf("Decode()[%d] unexpected error: %v", i, err)
		}
		if got.Flag != want.Flag || got.Seq != want.Seq || got.MsgID != want.MsgID || !bytes.Equal(got.Payload, want.Payload) {
			t.Errorf("Decode()[%d] = %+v, want %+v", i, got, want)
		}
	}

	// 所有帧读完后，再次 Decode 应返回 io.EOF（正常关闭语义）
	if _, err := codec.Decode(&buf); !errors.Is(err, io.EOF) {
		t.Errorf("Decode() after EOF = %v, want io.EOF", err)
	}
}

func TestDefaultCodec_FragmentedPacket(t *testing.T) {
	codec := NewCodec()
	want := &Message{
		Flag:    FlagEncrypted,
		Seq:     777,
		MsgID:   4002,
		Payload: []byte("fragmented-tcp-stream-payload"),
	}

	encoded, err := codec.Encode(nil, want)
	if err != nil {
		t.Fatalf("Encode() error: %v", err)
	}

	// 每次只允许读取 1 字节，模拟极端 TCP 半包拆包
	r := iotest.OneByteReader(bytes.NewReader(encoded))
	got, err := codec.Decode(r)
	if err != nil {
		t.Fatalf("Decode() with OneByteReader error: %v", err)
	}
	if got.Flag != want.Flag || got.Seq != want.Seq || got.MsgID != want.MsgID || !bytes.Equal(got.Payload, want.Payload) {
		t.Errorf("Decode() = %+v, want %+v", got, want)
	}
}

func TestDefaultCodec_EncodePayloadTooLarge(t *testing.T) {
	codec := NewCodec()
	msg := &Message{
		Seq:     1,
		MsgID:   1001,
		Payload: make([]byte, MaxPayloadSize+1),
	}
	if _, err := codec.Encode(nil, msg); !errors.Is(err, ErrPayloadTooLarge) {
		t.Errorf("Encode() error = %v, want ErrPayloadTooLarge", err)
	}
}

func TestDefaultCodec_DecodeErrors(t *testing.T) {
	codec := NewCodec()

	t.Run("oversized length rejected before alloc", func(t *testing.T) {
		var hdr [4]byte
		binary.BigEndian.PutUint32(hdr[:], FrameHeaderSize+MaxPayloadSize+1)
		_, err := codec.Decode(bytes.NewReader(hdr[:]))
		if !errors.Is(err, ErrPayloadTooLarge) {
			t.Errorf("Decode() error = %v, want ErrPayloadTooLarge", err)
		}
	})

	t.Run("frame shorter than header rejected without panic", func(t *testing.T) {
		for _, badLen := range []uint32{0, 1, FrameHeaderSize - 1} {
			var buf bytes.Buffer
			_ = binary.Write(&buf, binary.BigEndian, badLen)
			buf.Write(make([]byte, badLen))

			_, err := codec.Decode(&buf)
			if !errors.Is(err, ErrInvalidFrame) {
				t.Errorf("Decode(len=%d) error = %v, want ErrInvalidFrame", badLen, err)
			}
		}
	})

	t.Run("truncated after length returns ErrUnexpectedEOF", func(t *testing.T) {
		// 写入合法 Length，但后面一个字节都不给（连接在包头后断开）
		var hdr [4]byte
		binary.BigEndian.PutUint32(hdr[:], FrameHeaderSize+10)
		_, err := codec.Decode(bytes.NewReader(hdr[:]))
		if !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Errorf("Decode() truncated after length = %v, want io.ErrUnexpectedEOF", err)
		}
	})

	t.Run("truncated mid-payload returns ErrUnexpectedEOF", func(t *testing.T) {
		encoded, err := codec.Encode(nil, &Message{
			Seq:     10,
			MsgID:   2001,
			Payload: []byte("truncated-payload"),
		})
		if err != nil {
			t.Fatalf("Encode() error: %v", err)
		}
		_, err = codec.Decode(bytes.NewReader(encoded[:len(encoded)-3]))
		if !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Errorf("Decode() mid-payload truncated = %v, want io.ErrUnexpectedEOF", err)
		}
	})
}
