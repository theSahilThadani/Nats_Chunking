package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"nats-chunking-benchmark/pkg/protocol"
	"nats-chunking-benchmark/pkg/reassembler"

	"github.com/nats-io/nats.go"
)

var messageCount atomic.Int64
var totalBytes atomic.Int64

func main() {
	// Flags
	natsURL := flag.String("nats", nats.DefaultURL, "NATS server URL")
	ttl := flag.Duration("ttl", 30*time.Second, "Buffer TTL for incomplete messages")
	resendTimeout := flag.Duration("resend-timeout", 5*time.Second, "Time before requesting resend")
	flag.Parse()

	// Connect to NATS
	nc, err := nats.Connect(*natsURL,
		nats.MaxReconnects(-1),
		nats.ReconnectWait(time.Second),
	)
	if err != nil {
		log.Fatalf("Failed to connect to NATS:  %v", err)
	}
	defer nc.Close()

	fmt.Printf("Connected to NATS at %s\n", nc.ConnectedUrl())
	fmt.Printf("TTL: %v, Resend Timeout: %v\n", *ttl, *resendTimeout)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Handle graceful shutdown
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigChan
		fmt.Println("\nShutting down...")
		cancel()
	}()

	// Event handler - called when message is complete
	handler := func(msgID string, data []byte, metadata *reassembler.MessageMetadata) {
		count := messageCount.Add(1)
		totalBytes.Add(int64(len(data)))

		resendInfo := ""
		if metadata.ResendRequested {
			resendInfo = " [RESEND REQUESTED]"
		}

		fmt.Printf("[RECEIVED #%d] MsgID: %s, Size: %d bytes, Chunks: %d, Reassembly: %v%s\n",
			count,
			msgID[:8],
			metadata.TotalSize,
			metadata.TotalChunks,
			metadata.ReassemblyTime.Round(time.Microsecond),
			resendInfo,
		)
	}

	// Create reassembler
	cfg := reassembler.Config{
		TTL:             *ttl,
		ResendTimeout:   *resendTimeout,
		CleanupInterval: 10 * time.Second,
	}
	r := reassembler.New(nc, handler, cfg)
	r.StartCleanupRoutine(ctx)

	// Subscribe to chunked messages
	_, err = nc.Subscribe(protocol.SubjectChunked, func(msg *nats.Msg) {
		if err := r.ProcessMessage(msg); err != nil {
			log.Printf("[ERROR] Processing message:  %v", err)
		}
	})
	if err != nil {
		log.Fatalf("Failed to subscribe:  %v", err)
	}

	// Subscribe to direct messages
	_, err = nc.Subscribe(protocol.SubjectDirect, func(msg *nats.Msg) {
		count := messageCount.Add(1)
		totalBytes.Add(int64(len(msg.Data)))
		fmt.Printf("[RECEIVED DIRECT #%d] Size: %d bytes\n", count, len(msg.Data))
	})
	if err != nil {
		log.Fatalf("Failed to subscribe: %v", err)
	}

	fmt.Println("\nWaiting for messages...  (Press Ctrl+C to stop)")

	// Stats ticker
	statsTicker := time.NewTicker(10 * time.Second)
	defer statsTicker.Stop()

	for {
		select {
		case <-ctx.Done():
			printFinalStats()
			return
		case <-statsTicker.C:
			stats := r.GetStats()
			fmt.Printf("[STATS] Messages:  %d, Bytes: %d, Pending buffers: %v\n",
				messageCount.Load(), totalBytes.Load(), stats["pending_messages"])
		}
	}
}

func printFinalStats() {
	fmt.Println("\n" + "========================================================================================================================================================")
	fmt.Println("FINAL RECEIVER STATS")
	fmt.Println("\n" + "========================================================================================================================================================")
	fmt.Printf("Total Messages Received: %d\n", messageCount.Load())
	fmt.Printf("Total Bytes Received:     %d\n", totalBytes.Load())
	fmt.Println("\n" + "========================================================================================================================================================")
}
