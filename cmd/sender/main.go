package main

import (
	"context"
	"crypto/rand"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/nats-io/nats.go"
	"nats-chunking-benchmark/pkg/chunker"
	"nats-chunking-benchmark/pkg/protocol"
)

func main() {
	// Flags
	natsURL := flag.String("nats", nats.DefaultURL, "NATS server URL")
	mode := flag.String("mode", "chunked", "Mode: 'direct' or 'chunked'")
	size := flag.Int("size", 5*1024*1024, "Payload size in bytes (default: 5MB)")
	count := flag.Int("count", 10, "Number of messages to send")
	interval := flag.Duration("interval", 100*time.Millisecond, "Interval between messages")
	flag.Parse()

	// Connect to NATS
	nc, err := nats.Connect(*natsURL,
		nats.MaxReconnects(-1),
		nats.ReconnectWait(time.Second),
		nats.DisconnectErrHandler(func(nc *nats.Conn, err error) {
			log.Printf("Disconnected:  %v", err)
		}),
		nats.ReconnectHandler(func(nc *nats.Conn) {
			log.Printf("Reconnected to %v", nc.ConnectedUrl())
		}),
	)
	if err != nil {
		log.Fatalf("Failed to connect to NATS: %v", err)
	}
	defer nc.Close()

	fmt.Printf("Connected to NATS at %s\n", nc.ConnectedUrl())
	fmt.Printf("Mode: %s, Payload Size: %d bytes, Count: %d\n", *mode, *size, *count)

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

	// Create chunker
	c := chunker.New(nc)
	c.StartCleanupRoutine(ctx, 10*time.Second, 60*time.Second)

	// Generate random payload
	payload := make([]byte, *size)
	rand.Read(payload)

	fmt.Printf("\nStarting to send %d messages...\n", *count)

	subject := protocol.SubjectDirect
	if *mode == "chunked" {
		subject = protocol.SubjectChunked
	}

	for i := 0; i < *count; i++ {
		select {
		case <-ctx.Done():
			return
		default:
		}

		startTime := time.Now()

		var err error
		var msgID string

		if *mode == "direct" {
			err = c.SendDirect(ctx, subject, payload)
			msgID = fmt.Sprintf("direct-%d", i)
		} else {
			msgID, err = c.SendChunkedMessage(ctx, subject, payload)
		}

		elapsed := time.Since(startTime)

		if err != nil {
			log.Printf("[ERROR] Message %d failed: %v", i, err)
		} else {
			fmt.Printf("[SENT] Message %d (ID: %s) - %v\n", i+1, msgID[:8], elapsed)
		}

		time.Sleep(*interval)
	}

	fmt.Println("\nAll messages sent.  Waiting for cleanup...")
	time.Sleep(2 * time.Second)
}
