package chunker

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"nats-chunking-benchmark/pkg/protocol"
)

// chunker struct to handle chunking of messages
type Chunker struct {
	nc             *nats.Conn
	chunkSize      int
	mu             sync.Mutex
	pendingMessage map[string]*PendingMessage
}
type PendingMessage struct {
	MsgID     string
	Chunks    [][]byte
	CreatedAt time.Time
	AckChan   chan struct{}
}

// create new chunker instance
func New(nc *nats.Conn) *Chunker {
	c := &Chunker{
		nc:             nc,
		chunkSize:      protocol.ChunkSize,
		pendingMessage: make(map[string]*PendingMessage),
	}

	nc.Subscribe(protocol.SubjectResend, c.handleResendRequest)

	return c
}

// send direct message without chunking
func (c *Chunker) SendDirect(ctx context.Context, subject string, data []byte) error {
	return c.nc.Publish(subject, data)
}

// send chunked message
func (c *Chunker) SendChunkedMessage(ctx context.Context, subject string, data []byte) (string, error) {
	msgID := uuid.New().String()
	totalSize := len(data)

	//now finding number of chunks from total size and chunk size using ceiling
	numChunks := (totalSize + c.chunkSize - 1) / c.chunkSize

	// if size is less than chunk size, send direct
	if numChunks == 1 {
		msg := &nats.Msg{
			Subject: subject,
			Header:  nats.Header{},
			Data:    data,
		}
		msg.Header.Set(protocol.HeaderMsgID, msgID)
		msg.Header.Set(protocol.HeaderSeq, "0")
		msg.Header.Set(protocol.HeaderTotal, "1")
		msg.Header.Set(protocol.HeaderSize, fmt.Sprintf("%d", totalSize))

		return msgID, c.nc.PublishMsg(msg)
	}

	// send chunked messages
	// store chunks for potential resend requests
	chunks := make([][]byte, numChunks)
	for i := 0; i < numChunks; i++ {
		start := i * c.chunkSize
		end := start + c.chunkSize
		if end > totalSize {
			end = totalSize
		}
		chunkData := data[start:end]
		chunks[i] = chunkData

		msg := &nats.Msg{
			Subject: subject,
			Header:  nats.Header{},
			Data:    chunkData,
		}
		msg.Header.Set(protocol.HeaderMsgID, msgID)
		msg.Header.Set(protocol.HeaderSeq, fmt.Sprintf("%d", i))
		msg.Header.Set(protocol.HeaderTotal, fmt.Sprintf("%d", numChunks))
		msg.Header.Set(protocol.HeaderSize, fmt.Sprintf("%d", totalSize))

		if err := c.nc.PublishMsg(msg); err != nil {
			return msgID, fmt.Errorf("failed to publish chunk %d: %w", i, err)
		}
	}
	c.mu.Lock()
	c.pendingMessage[msgID] = &PendingMessage{
		MsgID:     msgID,
		Chunks:    chunks,
		CreatedAt: time.Now(),
		AckChan:   make(chan struct{}),
	}
	c.mu.Unlock()
	if err := c.nc.Flush(); err != nil {
		return msgID, fmt.Errorf("flush failed: %w", err)
	}
	return msgID, nil
}

// handle resend requests for missing chunks

func (c *Chunker) handleResendRequest(msg *nats.Msg) {
	msgID := msg.Header.Get("Resend-MsgID")
	seqStr := msg.Header.Get("Resend-Seq")
	c.mu.Lock()
	pending, exists := c.pendingMessage[msgID]
	c.mu.Unlock()
	if !exists {
		return
	}
	var seq int
	fmt.Sscanf(seqStr, "%d", &seq)

	if seq >= 0 && seq < len(pending.Chunks) {
		resendMsg := &nats.Msg{
			Subject: protocol.SubjectChunked,
			Data:    pending.Chunks[seq],
			Header:  nats.Header{},
		}
		resendMsg.Header.Set(protocol.HeaderMsgID, msgID)
		resendMsg.Header.Set(protocol.HeaderSeq, seqStr)
		resendMsg.Header.Set(protocol.HeaderTotal, fmt.Sprintf("%d", len(pending.Chunks)))
		resendMsg.Header.Set(protocol.HeaderSize, fmt.Sprintf("%d", c.getTotalSize(pending.Chunks)))
		resendMsg.Header.Set("Resend", "true")

		c.nc.PublishMsg(resendMsg)
	}
}

func (c *Chunker) getTotalSize(chunks [][]byte) int {
	total := 0
	for _, chunk := range chunks {
		total += len(chunk)
	}
	return total
}

// Cleanup removes old pending messages (call periodically)
func (c *Chunker) Cleanup(maxAge time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()

	now := time.Now()
	for msgID, pending := range c.pendingMessage {
		if now.Sub(pending.CreatedAt) > maxAge {
			delete(c.pendingMessage, msgID)
		}
	}
}

// AcknowledgeComplete marks a message as fully received
func (c *Chunker) AcknowledgeComplete(msgID string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.pendingMessage, msgID)
}

// StartCleanupRoutine runs periodic cleanup of old pending messages
func (c *Chunker) StartCleanupRoutine(ctx context.Context, interval, maxAge time.Duration) {
	ticker := time.NewTicker(interval)
	go func() {
		for {
			select {
			case <-ctx.Done():
				ticker.Stop()
				return
			case <-ticker.C:
				c.Cleanup(maxAge)
			}
		}
	}()
}
