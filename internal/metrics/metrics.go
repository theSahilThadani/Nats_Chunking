package metrics

import (
	"fmt"
	"sync"
	"time"

	"github.com/montanaflynn/stats"
)

// BenchmarkResult holds results for a single test run
type BenchmarkResult struct {
	Mode          string
	PayloadSize   int
	MessageCount  int
	TotalDuration time.Duration
	Latencies     []float64

	// Calculated metrics
	AvgLatency     float64
	P50Latency     float64
	P95Latency     float64
	P99Latency     float64
	MinLatency     float64
	MaxLatency     float64
	Throughput     float64
	MessagesPerSec float64
}

// Collector collects benchmark metrics
type Collector struct {
	mu        sync.Mutex
	latencies []float64
	startTime time.Time
	bytesSent int64
	msgCount  int
}

// New creates a new metrics Collector
func New() *Collector {
	return &Collector{
		latencies: make([]float64, 0, 10000),
	}
}

// Start marks the beginning of a benchmark
func (c *Collector) Start() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.startTime = time.Now()
	c.latencies = c.latencies[:0]
	c.bytesSent = 0
	c.msgCount = 0
}

// RecordLatency records a single message latency
func (c *Collector) RecordLatency(latency time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.latencies = append(c.latencies, float64(latency.Microseconds())/1000.0)
	c.msgCount++
}

// RecordBytes records bytes sent
func (c *Collector) RecordBytes(bytes int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.bytesSent += int64(bytes)
}

// Calculate computes final statistics
func (c *Collector) Calculate(mode string, payloadSize int) *BenchmarkResult {
	c.mu.Lock()
	defer c.mu.Unlock()

	totalDuration := time.Since(c.startTime)

	result := &BenchmarkResult{
		Mode:          mode,
		PayloadSize:   payloadSize,
		MessageCount:  c.msgCount,
		TotalDuration: totalDuration,
		Latencies:     make([]float64, len(c.latencies)),
	}
	copy(result.Latencies, c.latencies)

	if len(c.latencies) == 0 {
		return result
	}

	// Calculate percentiles
	result.AvgLatency, _ = stats.Mean(c.latencies)
	result.P50Latency, _ = stats.Percentile(c.latencies, 50)
	result.P95Latency, _ = stats.Percentile(c.latencies, 95)
	result.P99Latency, _ = stats.Percentile(c.latencies, 99)
	result.MinLatency, _ = stats.Min(c.latencies)
	result.MaxLatency, _ = stats.Max(c.latencies)

	// Throughput
	durationSecs := totalDuration.Seconds()
	if durationSecs > 0 {
		result.Throughput = float64(c.bytesSent) / (1024 * 1024) / durationSecs
		result.MessagesPerSec = float64(c.msgCount) / durationSecs
	}

	return result
}

// PrintResult outputs benchmark result in a nice format
func PrintResult(r *BenchmarkResult) {
	fmt.Println("\n" + "============================================================")
	fmt.Printf("BENCHMARK RESULT:  %s mode\n", r.Mode)
	fmt.Println("============================================================")
	fmt.Printf("Payload Size:     %s\n", formatBytes(r.PayloadSize))
	fmt.Printf("Message Count:    %d\n", r.MessageCount)
	fmt.Printf("Total Duration:   %v\n", r.TotalDuration.Round(time.Millisecond))
	fmt.Println("------------------------------------------------------------")
	fmt.Println("LATENCY (ms):")
	fmt.Printf("  Average:        %. 3f ms\n", r.AvgLatency)
	fmt.Printf("  P50 (median):   %.3f ms\n", r.P50Latency)
	fmt.Printf("  P95:            %.3f ms\n", r.P95Latency)
	fmt.Printf("  P99:            %.3f ms\n", r.P99Latency)
	fmt.Printf("  Min:            %.3f ms\n", r.MinLatency)
	fmt.Printf("  Max:            %.3f ms\n", r.MaxLatency)
	fmt.Println("------------------------------------------------------------")
	fmt.Println("THROUGHPUT:")
	fmt.Printf("  Data:           %.2f MB/s\n", r.Throughput)
	fmt.Printf("  Messages:       %. 2f msg/s\n", r.MessagesPerSec) // FIXED!
	fmt.Println("============================================================")
}

// PrintComparison outputs side-by-side comparison
func PrintComparison(direct, chunked *BenchmarkResult) {
	fmt.Println("\n" + "================================================================================")
	fmt.Println("BENCHMARK COMPARISON: Direct vs Chunked")
	fmt.Printf("Payload Size:  %s\n", formatBytes(direct.PayloadSize))
	fmt.Println("================================================================================")
	fmt.Printf("%-25s %15s %15s %15s\n", "Metric", "Direct", "Chunked", "Diff %")
	fmt.Println("--------------------------------------------------------------------------------")

	printCompRow("Avg Latency (ms)", direct.AvgLatency, chunked.AvgLatency)
	printCompRow("P50 Latency (ms)", direct.P50Latency, chunked.P50Latency)
	printCompRow("P95 Latency (ms)", direct.P95Latency, chunked.P95Latency)
	printCompRow("P99 Latency (ms)", direct.P99Latency, chunked.P99Latency)
	printCompRow("Throughput (MB/s)", direct.Throughput, chunked.Throughput)
	printCompRow("Messages/sec", direct.MessagesPerSec, chunked.MessagesPerSec)

	fmt.Println("================================================================================")

	// Winner summary
	fmt.Println("\nSUMMARY:")
	if direct.AvgLatency < chunked.AvgLatency {
		improvement := ((chunked.AvgLatency - direct.AvgLatency) / direct.AvgLatency) * 100
		fmt.Printf("  ✓ Direct mode is %. 1f%% faster in average latency\n", improvement)
	} else {
		improvement := ((direct.AvgLatency - chunked.AvgLatency) / chunked.AvgLatency) * 100
		fmt.Printf("  ✓ Chunked mode is %.1f%% faster in average latency\n", improvement)
	}

	if direct.Throughput > chunked.Throughput {
		improvement := ((direct.Throughput - chunked.Throughput) / chunked.Throughput) * 100
		fmt.Printf("  ✓ Direct mode has %.1f%% higher throughput\n", improvement)
	} else {
		improvement := ((chunked.Throughput - direct.Throughput) / direct.Throughput) * 100
		fmt.Printf("  ✓ Chunked mode has %.1f%% higher throughput\n", improvement)
	}
}

func printCompRow(name string, direct, chunked float64) {
	var diff float64
	if direct != 0 {
		diff = ((chunked - direct) / direct) * 100
	}
	fmt.Printf("%-25s %15.3f %15.3f %+14.1f%%\n", name, direct, chunked, diff)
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
	return fmt.Sprintf("%.1f %cB", float64(bytes)/float64(div), "KMGTPE"[exp])
}
