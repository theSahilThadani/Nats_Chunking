package reassembler

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"nats-chunking-benchmark/pkg/protocol"
)

type EventHandler func(msdID string, data []byte, metadata *MessageMetadata)

type MessageMetadata struct {
	MsgID           string
	TotalSize       int
	TotalChunks     int
	FirstChunkTime  time.Time
	CompleteTime    time.Time
	ReassemblyTime  time.Duration
	ResendRequested bool
}

// BufferEntry holds partial chunks for a message
type BufferEntry struct {
	MsgID           string
	Chunks          [][]byte // Indexed by sequence number
	Received        []bool   // Track which chunks arrived
	ReceivedCount   int
	TotalChunks     int
	TotalSize       int
	CreatedAt       time.Time
	LastActivityAt  time.Time
	ResendRequested bool
}

type Reassembler struct {
	nc      *nats.Conn
	mu      sync.RWMutex
	buffers map[string]*BufferEntry
	handler EventHandler

	// Configuration
	ttl             time.Duration
	resendTimeout   time.Duration
	cleanupInterval time.Duration
}

// Config for Reassembler
type Config struct {
	TTL             time.Duration // How long to wait for complete message
	ResendTimeout   time.Duration // How long to wait before requesting resend
	CleanupInterval time.Duration // How often to run cleanup
}

// DefaultConfig returns sensible defaults
func DefaultConfig() Config {
	return Config{
		TTL:             30 * time.Second,
		ResendTimeout:   5 * time.Second,
		CleanupInterval: 10 * time.Second,
	}
}
func New(nc *nats.Conn, handler EventHandler, cfg Config) *Reassembler {
	return &Reassembler{
		nc:              nc,
		buffers:         make(map[string]*BufferEntry),
		handler:         handler,
		ttl:             cfg.TTL,
		resendTimeout:   cfg.ResendTimeout,
		cleanupInterval: cfg.CleanupInterval,
	}
}

// ProcessMessage handles an incoming message (chunked or direct)
func (r *Reassembler) ProcessMessage(msg *nats.Msg) error {
	chunked, err := protocol.NewChunkedMessageFromHeaders(msg)
	if err != nil {
		return err
	}

	// Not a chunked message - process directly
	if chunked == nil {
		r.handler("", msg.Data, &MessageMetadata{
			TotalSize:   len(msg.Data),
			TotalChunks: 1,
		})
		return nil
	}

	return r.processChunk(chunked)
}
func (r *Reassembler) processChunk(chunk *protocol.ChunkedMessage) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	msgID := chunk.MsgID
	now := time.Now()
	//check if buffer exists or create new
	buffer, exists := r.buffers[chunk.MsgID]
	if !exists {
		buffer = &BufferEntry{
			MsgID:          msgID,
			Chunks:         make([][]byte, chunk.Total),
			Received:       make([]bool, chunk.Total),
			TotalChunks:    chunk.Total,
			TotalSize:      chunk.Size,
			CreatedAt:      now,
			LastActivityAt: now,
		}
		r.buffers[chunk.MsgID] = buffer
	}
	// validate sequence number
	if chunk.Seq < 0 || chunk.Seq >= buffer.TotalChunks {
		return fmt.Errorf("invalid sequence number %d for message %s", chunk.Seq, msgID)
	}
	//slot the chunk and handle out of order
	if !buffer.Received[chunk.Seq] {
		buffer.Chunks[chunk.Seq] = chunk.Payload
		buffer.Received[chunk.Seq] = true
		buffer.ReceivedCount++
		buffer.LastActivityAt = now
	}
	// Check if complete
	if buffer.ReceivedCount == buffer.TotalChunks {
		// Reassemble using scatter-gather pattern
		completeData := r.reassemble(buffer)

		metadata := &MessageMetadata{
			MsgID:           msgID,
			TotalSize:       len(completeData),
			TotalChunks:     buffer.TotalChunks,
			FirstChunkTime:  buffer.CreatedAt,
			CompleteTime:    now,
			ReassemblyTime:  now.Sub(buffer.CreatedAt),
			ResendRequested: buffer.ResendRequested,
		}

		// Clean up buffer
		delete(r.buffers, msgID)

		// Send ACK to sender
		r.sendAck(msgID)

		// Trigger handler
		r.handler(msgID, completeData, metadata)
	}

	return nil
}

// reassemble concatenates chunks in order (scatter-gather)
func (r *Reassembler) reassemble(entry *BufferEntry) []byte {
	// Pre-allocate for efficiency
	result := make([]byte, 0, entry.TotalSize)

	for _, chunk := range entry.Chunks {
		result = append(result, chunk...)
	}

	return result
}

// sendAck sends acknowledgment to sender
func (r *Reassembler) sendAck(msgID string) {
	msg := &nats.Msg{
		Subject: protocol.SubjectAck,
		Header:  nats.Header{},
	}
	msg.Header.Set("Ack-MsgID", msgID)
	r.nc.PublishMsg(msg)
}

// requestResend asks sender to resend missing chunks
func (r *Reassembler) requestResend(entry *BufferEntry) {
	entry.ResendRequested = true

	for seq, received := range entry.Received {
		if !received {
			msg := &nats.Msg{
				Subject: protocol.SubjectResend,
				Header:  nats.Header{},
			}
			msg.Header.Set("Resend-MsgID", entry.MsgID)
			msg.Header.Set("Resend-Seq", fmt.Sprintf("%d", seq))

			r.nc.PublishMsg(msg)
		}
	}
}

// StartCleanupRoutine runs periodic cleanup and resend requests
func (r *Reassembler) StartCleanupRoutine(ctx context.Context) {
	ticker := time.NewTicker(r.cleanupInterval)

	go func() {
		for {
			select {
			case <-ctx.Done():
				ticker.Stop()
				return
			case <-ticker.C:
				r.cleanup()
			}
		}
	}()
}

// cleanup removes expired buffers and requests resends
func (r *Reassembler) cleanup() {
	r.mu.Lock()
	defer r.mu.Unlock()

	now := time.Now()
	toDelete := []string{}

	for msgID, entry := range r.buffers {
		age := now.Sub(entry.CreatedAt)
		idleTime := now.Sub(entry.LastActivityAt)

		// TTL expired - discard incomplete message
		if age > r.ttl {
			fmt.Printf("[WARN] Message %s expired (received %d/%d chunks)\n",
				msgID, entry.ReceivedCount, entry.TotalChunks)
			toDelete = append(toDelete, msgID)
			continue
		}

		// Idle too long - request resend of missing chunks
		if idleTime > r.resendTimeout && !entry.ResendRequested {
			fmt.Printf("[INFO] Requesting resend for message %s (received %d/%d)\n",
				msgID, entry.ReceivedCount, entry.TotalChunks)
			r.requestResend(entry)
		}
	}

	// Delete expired entries
	for _, msgID := range toDelete {
		delete(r.buffers, msgID)
	}
}

// GetStats returns current buffer statistics
func (r *Reassembler) GetStats() map[string]interface{} {
	r.mu.RLock()
	defer r.mu.RUnlock()

	pendingMessages := len(r.buffers)
	pendingChunks := 0
	totalExpectedChunks := 0

	for _, entry := range r.buffers {
		pendingChunks += entry.ReceivedCount
		totalExpectedChunks += entry.TotalChunks
	}

	return map[string]interface{}{
		"pending_messages":      pendingMessages,
		"pending_chunks":        pendingChunks,
		"total_expected_chunks": totalExpectedChunks,
	}
}
