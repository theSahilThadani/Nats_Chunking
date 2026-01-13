package protocol

import (
	"github.com/nats-io/nats.go"

	"strconv"
)

// Header keys for chunked messages (TCP-like fragmentation)
const (
	HeaderMsgID    = "Msg-ID"
	HeaderSeq      = "Seq"
	HeaderTotal    = "Total"
	HeaderSize     = "Size"
	HeaderChecksum = "Checksum"
)
const (
	SubjectDirect  = "events.direct"
	SubjectChunked = "events.chunked"
	SubjectResend  = "events.resend" // For requesting missing chunks
	SubjectAck     = "events.ack"
)
const ChunkSize = 1 * 1024 * 1024 // 1 MB

//chunked message for nats server modeling

type ChunkedMessage struct {
	MsgID   string
	Seq     int
	Total   int
	Size    int
	Payload []byte
}

//resend request when chunks are missing

type ResendRequest struct {
	MsgID      string
	MissingSeq []int
}

func NewChunkedMessageFromHeaders(msg *nats.Msg) (*ChunkedMessage, error) {
	if msg.Header == nil {
		return nil, nil
	}
	seq, _ := strconv.Atoi(msg.Header.Get(HeaderSeq))
	total, _ := strconv.Atoi(msg.Header.Get(HeaderTotal))
	size, _ := strconv.Atoi(msg.Header.Get(HeaderSize))

	return &ChunkedMessage{
		MsgID:   msg.Header.Get(HeaderMsgID),
		Seq:     seq,
		Total:   total,
		Size:    size,
		Payload: msg.Data,
	}, nil
}

func (cm *ChunkedMessage) ToNATSHeader() *nats.Header {
	h := nats.Header{}
	h.Set(HeaderMsgID, cm.MsgID)
	h.Set(HeaderSeq, strconv.Itoa(cm.Seq))
	h.Set(HeaderTotal, strconv.Itoa(cm.Total))
	h.Set(HeaderSize, strconv.Itoa(cm.Size))
	return &h
}
