// Shows the correct pattern for production:
// - Manual offset commit after processing
// - Graceful shutdown on SIGTERM/SIGINT
// - Error handling that doesn't lose messages

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// SecurityEvent must match the producer struct exactly
type SecurityEvent struct {
	TenantID    string    `json:"tenant_id"`
	EndpointID  string    `json:"endpoint_id"`
	EventType   string    `json:"event_type"`
	Severity    string    `json:"severity"`
	ProcessName string    `json:"process_name"`
	Timestamp   time.Time `json:"timestamp"`
}

func main() {
	broker := os.Getenv("KAFKA_BROKER")
	if broker == "" {
		broker = "localhost:9092"
	}

	topic := os.Getenv("KAFKA_TOPIC")
	if topic == "" {
		log.Fatal("KAFKA_TOPIC is required")
	}

	groupID := os.Getenv("KAFKA_GROUP_ID")
	if groupID == "" {
		log.Fatal("KAFKA_GROUP_ID is required")
	}

	client, err := kgo.NewClient(
		kgo.SeedBrokers(broker),
		kgo.ConsumerGroup(groupID),
		kgo.ConsumeTopics(topic),
		// AutoCommitMarks — only commits offsets we explicitly mark
		// This is the safe pattern — no message is lost if processing fails
		kgo.AutoCommitMarks(),
		// Start from earliest on first run
		// After that the committed offset takes over automatically
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		log.Fatalf("failed to create kafka client: %v", err)
	}
	defer client.Close()

	// Graceful shutdown — listen for SIGTERM or SIGINT
	// Kubernetes sends SIGTERM when a pod is deleted or scaled down
	// This gives the consumer time to finish processing current batch
	// and commit offsets before exiting — no message loss on shutdown
	ctx, cancel := signal.NotifyContext(context.Background(),
		syscall.SIGTERM,
		syscall.SIGINT,
	)
	defer cancel()

	fmt.Printf("consumer started — group=%s topic=%s\n", groupID, topic)

	// Main processing loop
	for {
		// PollFetches blocks until records are available or context is cancelled
		fetches := client.PollFetches(ctx)

		// Context cancelled — graceful shutdown
		if ctx.Err() != nil {
			fmt.Println("shutdown signal received — stopping consumer cleanly")
			return
		}

		// Log fetch errors but continue — transient network issues
		// should not crash the consumer
		if errs := fetches.Errors(); len(errs) > 0 {
			for _, e := range errs {
				log.Printf("fetch error topic=%s partition=%d: %v",
					e.Topic, e.Partition, e.Err)
			}
			continue
		}

		// Process each record in the batch
		fetches.EachRecord(func(record *kgo.Record) {
			// Deserialize
			var event SecurityEvent
			if err := json.Unmarshal(record.Value, &event); err != nil {
				// Bad message — log and skip
				// Do NOT mark as processed — it will be retried
				// In production you would send this to a dead letter topic
				log.Printf("failed to unmarshal record offset=%d: %v",
					record.Offset, err)
				return
			}

			// Process the event
			// In production this would be: enrich, detect, store, alert
			if err := processEvent(event); err != nil {
				// Processing failed — do NOT mark as processed
				// Consumer will retry this message
				log.Printf("failed to process event endpoint=%s: %v",
					event.EndpointID, err)
				return
			}

			// Only mark as processed AFTER successful processing
			// This is the key pattern — offset is committed only on success
			// If the pod dies before this line, the message is reprocessed
			client.MarkCommitRecords(record)
		})
	}
}

// processEvent handles a single security event
// In production this would call detection engine, enrich with Redis,
// write to data lake, trigger alerts etc.
func processEvent(event SecurityEvent) error {
	fmt.Printf("processed: tenant=%s endpoint=%s type=%s severity=%s process=%s\n",
		event.TenantID,
		event.EndpointID,
		event.EventType,
		event.Severity,
		event.ProcessName,
	)
	return nil
}
