// Consumer with batch processing and Redis pipelining
//
// The problem it solves:
// At 50 events/second, doing 1 Redis GET per event = 50 network round trips
// With pipelining, all 50 GETs go out in 1 call = 50x faster
//
// Without pipelining: 50 events × 200µs per GET = 10,000µs = 10ms
// With pipelining:    50 events in 1 pipeline    =    200µs = 50x faster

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

	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kgo"
)

// SecurityEvent represents a security telemetry event
// Must match the producer struct exactly — if one changes, so must the other
type SecurityEvent struct {
	TenantID    string    `json:"tenant_id"`
	EndpointID  string    `json:"endpoint_id"`
	EventType   string    `json:"event_type"`
	Severity    string    `json:"severity"`
	ProcessName string    `json:"process_name"`
	Timestamp   time.Time `json:"timestamp"`
}

// TenantMetadata is what we look up in Redis to enrich each event
// Stored as: tenant:abc -> {"tier":"enterprise","region":"EU",...}
type TenantMetadata struct {
	Tier            string `json:"tier"`
	Region          string `json:"region"`
	MaxEventsPerSec int    `json:"max_events_per_sec"`
}

// EnrichedEvent is the final result — original event + tenant context
type EnrichedEvent struct {
	SecurityEvent        // embeds all SecurityEvent fields
	Tier          string `json:"tier"`
	Region        string `json:"region"`
}

const (
	// BatchSize — how many events to accumulate before processing
	// Higher = more throughput, more latency per event
	// Lower = less throughput, less latency per event
	// In production this is tuned to actual traffic volume
	BatchSize = 50

	// FlushTimeout — if the batch doesn't reach BatchSize within this time,
	// process it anyway. Prevents events from waiting indefinitely when
	// traffic is low or the producer is slow
	FlushTimeout = 5 * time.Second
)

func main() {
	// Configuration from environment variables
	// In Kubernetes these come from the deployment yaml
	broker := os.Getenv("KAFKA_BROKER")
	if broker == "" {
		broker = "localhost:9092"
	}

	// The topic defines which tenant this consumer belongs to
	// Example: tenant-abc-events, tenant-xyz-events
	topic := os.Getenv("KAFKA_TOPIC")
	if topic == "" {
		log.Fatal("KAFKA_TOPIC is required")
	}

	// The consumer group defines which group processes this topic
	// Kafka assigns partitions to consumers within the group
	// Example: processor-abc, processor-xyz
	groupID := os.Getenv("KAFKA_GROUP_ID")
	if groupID == "" {
		log.Fatal("KAFKA_GROUP_ID is required")
	}

	redisAddr := os.Getenv("REDIS_ADDR")
	if redisAddr == "" {
		redisAddr = "localhost:6379"
	}

	// Initialize the Redis client
	// DialTimeout — how long to wait to connect
	// ReadTimeout — how long to wait for a response
	rdb := redis.NewClient(&redis.Options{
		Addr:         redisAddr,
		DialTimeout:  5 * time.Second,
		ReadTimeout:  2 * time.Second,
		WriteTimeout: 2 * time.Second,
	})

	// ctx is cancelled automatically when SIGTERM or SIGINT arrives
	// Kubernetes sends SIGTERM when scaling to 0 or doing a rolling update
	// Without this the pod dies mid-batch and those messages get reprocessed
	ctx, cancel := signal.NotifyContext(context.Background(),
		syscall.SIGTERM, // Kubernetes signal on scale-down or pod deletion
		syscall.SIGINT,  // Ctrl+C in local development
	)
	defer cancel()

	// Verify Redis connection on startup
	// Fail fast if Redis is unavailable
	if err := rdb.Ping(ctx).Err(); err != nil {
		log.Fatalf("failed to connect to Redis: %v", err)
	}
	fmt.Println("redis connection established")

	// Initialize the Kafka client
	client, err := kgo.NewClient(
		kgo.SeedBrokers(broker),
		// ConsumerGroup — Kafka assigns partitions to this consumer
		// If there are multiple pod replicas, Kafka balances the partitions
		kgo.ConsumerGroup(groupID),
		// ConsumeTopics — which topic(s) to read
		kgo.ConsumeTopics(topic),
		// AutoCommitMarks — only commits offsets we explicitly mark
		// via client.MarkCommitRecords() after successful processing
		// Guarantees at-least-once: if the pod dies, the message is reprocessed
		kgo.AutoCommitMarks(),
		// ConsumeResetOffset — on first run, start from the beginning
		// On subsequent runs, the committed offset takes precedence
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		log.Fatalf("failed to create kafka client: %v", err)
	}
	defer client.Close()

	fmt.Printf("batch consumer started — group=%s topic=%s batchSize=%d\n",
		groupID, topic, BatchSize)

	// batch accumulates Kafka records until it reaches BatchSize
	// make(slice, initial_length, capacity) — pre-allocated capacity for efficiency
	batch := make([]*kgo.Record, 0, BatchSize)

	// lastFlush tracks when the batch was last processed
	// Used for FlushTimeout — process even if the batch isn't full
	lastFlush := time.Now()

	// Infinite loop — the consumer stays open and keeps listening
	// Only exits when SIGTERM or SIGINT arrives (ctx.Err() != nil)
	for {
		// PollFetches blocks until events are available on Kafka
		// or until ctx is cancelled (SIGTERM)
		fetches := client.PollFetches(ctx)

		// ctx was cancelled — time to exit cleanly
		if ctx.Err() != nil {
			// Process whatever is left in the batch before exiting
			// Without this, those events would be left unprocessed and uncommitted
			if len(batch) > 0 {
				fmt.Printf("shutting down: processing %d remaining events\n", len(batch))
				processBatch(ctx, batch, rdb, client)
			}
			fmt.Println("shutdown complete — consumer stopped cleanly")
			return
		}

		// Fetch errors — log and continue
		// Don't crash the consumer on transient network or broker errors
		if errs := fetches.Errors(); len(errs) > 0 {
			for _, e := range errs {
				log.Printf("fetch error topic=%s partition=%d: %v",
					e.Topic, e.Partition, e.Err)
			}
			continue
		}

		// Iterate over each received record and accumulate it in the batch
		fetches.EachRecord(func(record *kgo.Record) {
			batch = append(batch, record)

			// If the batch reached the max size, process it now
			if len(batch) >= BatchSize {
				processBatch(ctx, batch, rdb, client)
				batch = batch[:0]      // reset the slice without freeing memory
				lastFlush = time.Now() // reset the flush timer
			}
		})

		// FlushTimeout — if 5 seconds passed and the batch hasn't reached BatchSize,
		// process it anyway so events don't sit around waiting
		// This happens when the producer is slow or traffic is low
		if len(batch) > 0 && time.Since(lastFlush) > FlushTimeout {
			fmt.Printf("timeout flush: processing %d events (incomplete batch)\n",
				len(batch))
			processBatch(ctx, batch, rdb, client)
			batch = batch[:0]
			lastFlush = time.Now()
		}
	}
}

// processBatch enriches every event in the batch using Redis pipelining
//
// Flow:
// 1. Deserialize all events in the batch
// 2. Queue all the Redis GETs into a pipeline (not executed yet)
// 3. Execute the pipeline — 1 single network call for all GETs
// 4. Process the results and enrich each event
// 5. Commit offsets only for events processed successfully
func processBatch(
	ctx context.Context,
	records []*kgo.Record,
	rdb *redis.Client,
	client *kgo.Client,
) {
	if len(records) == 0 {
		return
	}

	start := time.Now()

	// STEP 1 — Deserialize all events in the batch
	// Separate the valid ones from the invalid ones before the pipeline
	events := make([]SecurityEvent, 0, len(records))
	validRecords := make([]*kgo.Record, 0, len(records))

	for _, record := range records {
		var event SecurityEvent
		// json.Unmarshal tries to fill the struct with the record's JSON
		// &event is a pointer — writes directly into the variable
		if err := json.Unmarshal(record.Value, &event); err != nil {
			// Corrupt JSON — log and drop
			// In production: send to a dead letter topic for investigation
			log.Printf("unmarshal failed offset=%d: %v", record.Offset, err)
			continue
		}
		events = append(events, event)
		validRecords = append(validRecords, record)
	}

	// STEP 2 — Prepare the Redis pipeline
	// pipe.Get() does NOT execute the GET yet — it just queues it in memory
	// All the GETs will run together in pipe.Exec()
	pipe := rdb.Pipeline()

	// cmds holds the references to each queued command
	// We use them afterward to read the individual results
	cmds := make([]*redis.StringCmd, len(events))
	for i, event := range events {
		key := fmt.Sprintf("tenant:%s", event.TenantID)
		cmds[i] = pipe.Get(ctx, key) // queue the GET, don't execute yet
	}

	// STEP 3 — Execute all the GETs in a single network call
	// This is where the pipelining magic happens
	// With 50 events -> 50 GETs in 1 round trip instead of 50 round trips
	_, err := pipe.Exec(ctx)
	if err != nil && err != redis.Nil {
		// redis.Nil isn't a real error — it just means some key doesn't exist
		// Any other error is an actual problem
		log.Printf("pipeline exec failed: %v", err)
		return
	}

	// STEP 4 — Read the pipeline results and enrich each event
	successCount := 0
	for i, cmd := range cmds {
		metadataJSON, err := cmd.Result()
		if err != nil {
			// Cache miss — the key doesn't exist in Redis
			// Can happen if Redis was restarted and lost its data
			// Still commit the offset so we don't block the pipeline
			log.Printf("cache miss tenant=%s", events[i].TenantID)
			client.MarkCommitRecords(validRecords[i])
			continue
		}

		// Deserialize the tenant metadata
		var metadata TenantMetadata
		if err := json.Unmarshal([]byte(metadataJSON), &metadata); err != nil {
			log.Printf("metadata unmarshal failed: %v", err)
			client.MarkCommitRecords(validRecords[i])
			continue
		}

		// Build the enriched event
		// SecurityEvent embedded — inherits all its fields
		enriched := EnrichedEvent{
			SecurityEvent: events[i],
			Tier:          metadata.Tier,
			Region:        metadata.Region,
		}

		// In production the real logic goes here:
		// -> threat detection engine
		// -> write to data lake
		// -> fire alerts if severity == critical
		// -> update endpoint state
		fmt.Printf("enriched: tenant=%s endpoint=%s type=%s severity=%s tier=%s region=%s\n",
			enriched.TenantID,
			enriched.EndpointID,
			enriched.EventType,
			enriched.Severity,
			enriched.Tier,
			enriched.Region,
		)

		// Commit the offset ONLY after successful processing
		// If the pod dies before this line, the message is reprocessed
		// That's at-least-once delivery — we prefer reprocessing over losing data
		client.MarkCommitRecords(validRecords[i])
		successCount++
	}

	elapsed := time.Since(start)
	fmt.Printf("batch complete: %d/%d events in %v\n",
		successCount, len(records), elapsed)
}
