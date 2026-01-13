package main

import (
	"context"
	"crypto/rand"
	"flag"
	"fmt"
	"log"
	"sync"
	"time"

	"nats-chunking-benchmark/internal/metrics"
	"nats-chunking-benchmark/pkg/chunker"
	"nats-chunking-benchmark/pkg/protocol"
	"nats-chunking-benchmark/pkg/reassembler"

	"github.com/nats-io/nats.go"
)

// Test configurations
var payloadSizes = []int{
	100 * 1024,      // 100 KB
	512 * 1024,      // 512 KB
	1 * 1024 * 1024, // 1 MB
	2 * 1024 * 1024, // 2 MB
	4 * 1024 * 1024, // 4 MB
	8 * 1024 * 1024, // 8 MB
}

func main() {
	natsURL := flag.String("nats", nats.DefaultURL, "NATS server URL")
	msgCount := flag.Int("count", 100, "Messages per test")
	warmup := flag.Int("warmup", 10, "Warmup messages (not counted)")
	flag.Parse()

	fmt.Println("======================================================================================================================================================================================================")
	fmt.Println("NATS CHUNKING BENCHMARK")
	fmt.Println("======================================================================================================================================================================================================")
	fmt.Printf("NATS URL: %s\n", *natsURL)
	fmt.Printf("Messages per test: %d\n", *msgCount)
	fmt.Printf("Warmup messages: %d\n", *warmup)
	fmt.Printf("Payload sizes: %v\n", payloadSizes)
	fmt.Println("======================================================================================================================================================================================================")

	// Connect sender
	senderNC, err := nats.Connect(*natsURL,
		nats.Name("benchmark-sender"),
	)
	if err != nil {
		log.Fatalf("Sender failed to connect: %v", err)
	}
	defer senderNC.Close()

	// Connect receiver
	receiverNC, err := nats.Connect(*natsURL,
		nats.Name("benchmark-receiver"),
	)
	if err != nil {
		log.Fatalf("Receiver failed to connect: %v", err)
	}
	defer receiverNC.Close()

	ctx := context.Background()

	// Results storage
	var allResults []*metrics.BenchmarkResult

	for _, payloadSize := range payloadSizes {
		fmt.Printf("\n\n>>> Testing payload size: %d bytes <<<\n", payloadSize)

		// Run direct mode benchmark
		directResult := runBenchmark(ctx, senderNC, receiverNC, "direct", payloadSize, *msgCount, *warmup)
		allResults = append(allResults, directResult)
		metrics.PrintResult(directResult)

		time.Sleep(2 * time.Second) // Cool down

		// Run chunked mode benchmark
		chunkedResult := runBenchmark(ctx, senderNC, receiverNC, "chunked", payloadSize, *msgCount, *warmup)
		allResults = append(allResults, chunkedResult)
		metrics.PrintResult(chunkedResult)

		// Print comparison
		metrics.PrintComparison(directResult, chunkedResult)

		time.Sleep(2 * time.Second) // Cool down between sizes
	}

	// Final summary
	printFinalSummary(allResults)
}

func runBenchmark(ctx context.Context, senderNC, receiverNC *nats.Conn, mode string, payloadSize, msgCount, warmup int) *metrics.BenchmarkResult {
	fmt.Printf("\nRunning %s mode benchmark.. .\n", mode)

	collector := metrics.New()

	//var wg sync.WaitGroup
	receivedCount := 0
	var mu sync.Mutex

	// Determine subject
	subject := protocol.SubjectDirect
	if mode == "chunked" {
		subject = protocol.SubjectChunked
	}

	// Latency tracking channel
	latencyChan := make(chan time.Duration, msgCount+warmup)

	// Setup receiver
	var sub *nats.Subscription
	var reassemblerInst *reassembler.Reassembler

	if mode == "direct" {
		var err error
		sub, err = receiverNC.Subscribe(subject, func(msg *nats.Msg) {
			receiveTime := time.Now()

			// Extract send time from first 8 bytes
			if len(msg.Data) >= 8 {
				sendTime := time.Unix(0, int64(msg.Data[0])|int64(msg.Data[1])<<8|int64(msg.Data[2])<<16|int64(msg.Data[3])<<24|
					int64(msg.Data[4])<<32|int64(msg.Data[5])<<40|int64(msg.Data[6])<<48|int64(msg.Data[7])<<56)
				latency := receiveTime.Sub(sendTime)
				latencyChan <- latency
			}

			mu.Lock()
			receivedCount++
			mu.Unlock()
		})
		if err != nil {
			log.Fatalf("Failed to subscribe:  %v", err)
		}
	} else {
		// Chunked mode uses reassembler
		handler := func(msgID string, data []byte, metadata *reassembler.MessageMetadata) {
			receiveTime := time.Now()

			if len(data) >= 8 {
				sendTime := time.Unix(0, int64(data[0])|int64(data[1])<<8|int64(data[2])<<16|int64(data[3])<<24|
					int64(data[4])<<32|int64(data[5])<<40|int64(data[6])<<48|int64(data[7])<<56)
				latency := receiveTime.Sub(sendTime)
				latencyChan <- latency
			}

			mu.Lock()
			receivedCount++
			mu.Unlock()
		}

		cfg := reassembler.DefaultConfig()
		reassemblerInst = reassembler.New(receiverNC, handler, cfg)
		reassemblerInst.StartCleanupRoutine(ctx)

		var err error
		sub, err = receiverNC.Subscribe(subject, func(msg *nats.Msg) {
			reassemblerInst.ProcessMessage(msg)
		})
		if err != nil {
			log.Fatalf("Failed to subscribe:  %v", err)
		}
	}
	defer sub.Unsubscribe()

	// Create chunker for sending
	c := chunker.New(senderNC)

	// Generate payload with timestamp placeholder
	payload := make([]byte, payloadSize)
	rand.Read(payload)

	// Warmup
	fmt.Printf("Warming up with %d messages...\n", warmup)
	for i := 0; i < warmup; i++ {
		sendPayload := make([]byte, payloadSize)
		copy(sendPayload, payload)
		embedTimestamp(sendPayload)

		if mode == "direct" {
			senderNC.Publish(subject, sendPayload)
		} else {
			c.SendChunkedMessage(ctx, subject, sendPayload)
		}
	}
	senderNC.Flush()
	time.Sleep(time.Second) // Let warmup complete

	// Clear warmup latencies
	for len(latencyChan) > 0 {
		<-latencyChan
	}
	receivedCount = 0

	// Start benchmark
	collector.Start()

	fmt.Printf("Sending %d messages...\n", msgCount)
	for i := 0; i < msgCount; i++ {
		sendPayload := make([]byte, payloadSize)
		copy(sendPayload, payload)
		embedTimestamp(sendPayload)

		if mode == "direct" {
			senderNC.Publish(subject, sendPayload)
		} else {
			c.SendChunkedMessage(ctx, subject, sendPayload)
		}
		collector.RecordBytes(payloadSize)
	}
	senderNC.Flush()

	// Wait for all messages to be received
	timeout := time.After(30 * time.Second)
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

WaitLoop:
	for {
		select {
		case <-timeout:
			fmt.Printf("[WARN] Timeout!  Only received %d/%d messages\n", receivedCount, msgCount)
			break WaitLoop
		case <-ticker.C:
			mu.Lock()
			if receivedCount >= msgCount {
				mu.Unlock()
				break WaitLoop
			}
			mu.Unlock()
		}
	}

	// Collect latencies
	close(latencyChan)
	for lat := range latencyChan {
		collector.RecordLatency(lat)
	}

	return collector.Calculate(mode, payloadSize)
}

func embedTimestamp(data []byte) {
	now := time.Now().UnixNano()
	data[0] = byte(now)
	data[1] = byte(now >> 8)
	data[2] = byte(now >> 16)
	data[3] = byte(now >> 24)
	data[4] = byte(now >> 32)
	data[5] = byte(now >> 40)
	data[6] = byte(now >> 48)
	data[7] = byte(now >> 56)
}

func printFinalSummary(results []*metrics.BenchmarkResult) {
	fmt.Println("======================================================================================================================================================================================================")
	fmt.Println("FINAL SUMMARY - ALL PAYLOAD SIZES")
	fmt.Println("======================================================================================================================================================================================================")
	fmt.Printf("%-12s %-10s %12s %12s %12s %12s\n",
		"Size", "Mode", "Avg (ms)", "P99 (ms)", "MB/s", "msg/s")
	fmt.Println("======================================================================================================================================================================================================")

	for _, r := range results {
		sizeStr := formatBytes(r.PayloadSize)
		fmt.Printf("%-12s %-10s %12.3f %12.3f %12.2f %12.2f\n",
			sizeStr, r.Mode, r.AvgLatency, r.P99Latency, r.Throughput, r.MessagesPerSec)
	}
	fmt.Println("======================================================================================================================================================================================================")

	// Recommendations
	fmt.Println("\nRECOMMENDATIONS:")
	fmt.Println("======================================================================================================================================================================================================")

	// Find crossover point
	for i := 0; i < len(results)-1; i += 2 {
		direct := results[i]
		chunked := results[i+1]

		if chunked.AvgLatency < direct.AvgLatency {
			fmt.Printf("✓ For payloads >= %s, CHUNKED mode is recommended\n",
				formatBytes(direct.PayloadSize))
			break
		}
	}
}

func formatBytes(bytes int) string {
	const unit = 1024
	if bytes < unit {
		return fmt.Sprintf("%d B", bytes)
	}
	div, exp := int64(unit), 0
	for n := bytes / unit; n >= unit; n /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.0f %cB", float64(bytes)/float64(div), "KMGTPE"[exp])
}
