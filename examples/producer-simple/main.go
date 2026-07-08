package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// SecurityEvent represents a real security telemetry event
// In production this would come from an actual endpoint agent
type SecurityEvent struct {
	TenantID    string    `json:"tenant_id"`
	EndpointID  string    `json:"endpoint_id"`
	EventType   string    `json:"event_type"`
	Severity    string    `json:"severity"`
	ProcessName string    `json:"process_name"`
	Timestamp   time.Time `json:"timestamp"`
}

func main() {
	// In production these come from environment variables or a config service
	broker := os.Getenv("KAFKA_BROKER")
	if broker == "" {
		broker = "localhost:9092"
	}

	topic := os.Getenv("KAFKA_TOPIC")
	if topic == "" {
		log.Fatal("KAFKA_TOPIC is required")
	}

	// Create Kafka client
	// This is all you need for a production producer
	client, err := kgo.NewClient(
		kgo.SeedBrokers(broker),
		// acks=all — wait for all ISR to confirm before returning
		// No message loss even if a broker dies right after the write
		kgo.RequiredAcks(kgo.AllISRAcks()),
		// If a write fails transiently, retry up to 5 times
		kgo.RecordRetries(5),
		// Idempotent producer — prevents duplicate messages on retry
		// Requires acks=all
		kgo.RequireStableFetchOffsets(),
	)
	if err != nil {
		log.Fatalf("failed to create kafka client: %v", err)
	}
	defer client.Close()

	ctx := context.Background()

	// In a real service this event would come from the endpoint agent
	// via gRPC or HTTP — here we just build one manually
	event := SecurityEvent{
		TenantID:    "abc",
		EndpointID:  "endpoint-prod-001",
		EventType:   "process_start",
		Severity:    "high",
		ProcessName: "powershell.exe",
		Timestamp:   time.Now().UTC(),
	}

	// Serialize to JSON
	payload, err := json.Marshal(event)
	if err != nil {
		log.Fatalf("failed to marshal event: %v", err)
	}

	// Build the Kafka record
	// Key = EndpointID — guarantees all events from same endpoint
	// go to the same partition, preserving order per endpoint
	record := &kgo.Record{
		Topic: topic,
		Key:   []byte(event.EndpointID),
		Value: payload,
	}

	// ProduceSync — blocks until broker confirms the write
	// With AllISRAcks this means all in-sync replicas confirmed
	results := client.ProduceSync(ctx, record)
	if err := results.FirstErr(); err != nil {
		log.Fatalf("failed to produce: %v", err)
	}

	// Log what was produced — in production use structured logging
	fmt.Printf("produced event: tenant=%s endpoint=%s type=%s partition=%d offset=%d\n",
		event.TenantID,
		event.EndpointID,
		event.EventType,
		results[0].Record.Partition,
		results[0].Record.Offset,
	)
}
