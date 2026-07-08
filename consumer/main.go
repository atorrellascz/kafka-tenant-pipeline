// Reads endpoint telemetry events from Kafka and enriches them with Redis
// One consumer group per tenant — each group processes its own topic
// Commits offset only after successful processing — no data loss

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.uber.org/zap"
)

// EndpointEvent mirrors the producer struct — must match exactly
type EndpointEvent struct {
	TenantID   string    `json:"tenant_id"`
	EndpointID string    `json:"endpoint_id"`
	EventType  string    `json:"event_type"`
	Severity   string    `json:"severity"`
	Timestamp  time.Time `json:"timestamp"`
}

// TenantMetadata is what we fetch from Redis to enrich each event
// Stored as: tenant:abc -> {"tier":"enterprise","region":"EU","max_events_per_sec":100}
type TenantMetadata struct {
	Tier            string `json:"tier"`
	Region          string `json:"region"`
	MaxEventsPerSec int    `json:"max_events_per_sec"`
}

// EnrichedEvent is the final output — original event + tenant context
type EnrichedEvent struct {
	EndpointEvent
	Tier   string `json:"tier"`
	Region string `json:"region"`
}

func main() {
	// Initialize structured logger
	logger, _ := zap.NewProduction()
	defer logger.Sync()

	// Get configuration from environment variables
	// These will be set in the Kubernetes deployment yaml
	broker := os.Getenv("KAFKA_BROKER")
	if broker == "" {
		broker = "kafka-tenant-pipeline-kafka-bootstrap.kafka.svc.cluster.local:9092"
	}

	tenantID := os.Getenv("TENANT_ID")
	if tenantID == "" {
		logger.Fatal("TENANT_ID environment variable is required")
	}

	redisAddr := os.Getenv("REDIS_ADDR")
	if redisAddr == "" {
		redisAddr = "redis.redis.svc.cluster.local:6379"
	}

	// Build topic and consumer group names from tenant ID
	// Convention: tenant-{id}-events and processor-{id}
	topic := fmt.Sprintf("tenant-%s-events", tenantID)
	groupID := fmt.Sprintf("processor-%s", tenantID)

	logger.Info("starting consumer",
		zap.String("tenant", tenantID),
		zap.String("topic", topic),
		zap.String("group", groupID),
		zap.String("broker", broker),
		zap.String("redis", redisAddr),
	)

	// Initialize Redis client
	// Redis is used as a low-latency lookup for tenant metadata
	// ~200µs per lookup vs ~10ms for a database call
	rdb := redis.NewClient(&redis.Options{
		Addr:         redisAddr,
		DialTimeout:  5 * time.Second,
		ReadTimeout:  2 * time.Second,
		WriteTimeout: 2 * time.Second,
	})

	ctx := context.Background()

	// Verify Redis connection on startup
	if err := rdb.Ping(ctx).Err(); err != nil {
		logger.Fatal("failed to connect to redis", zap.Error(err))
	}
	logger.Info("redis connection established")

	// Initialize Kafka consumer client
	client, err := kgo.NewClient(
		kgo.SeedBrokers(broker),
		// ConsumerGroup — Kafka will assign partitions to this consumer
		// Multiple instances of this consumer share the partitions
		kgo.ConsumerGroup(groupID),
		// ConsumeTopics — which topics this consumer reads from
		kgo.ConsumeTopics(topic),
		// AutoCommitMarks — commit offsets automatically after processing
		// We manually mark records as processed for exactly-once behavior
		kgo.AutoCommitMarks(),
		// Start from the earliest available offset on first run
		// After that, the committed offset takes over
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		logger.Fatal("failed to create kafka client", zap.Error(err))
	}
	defer client.Close()

	logger.Info("kafka consumer started, waiting for events...")

	// Main processing loop — runs forever
	for {
		// PollFetches blocks until records are available
		// Returns a batch of records from one or more partitions
		fetches := client.PollFetches(ctx)

		// Check for fetch errors — log and continue
		if errs := fetches.Errors(); len(errs) > 0 {
			for _, err := range errs {
				logger.Error("fetch error",
					zap.String("topic", err.Topic),
					zap.Int32("partition", err.Partition),
					zap.Error(err.Err),
				)
			}
			continue
		}

		// Iterate over each record in the batch
		fetches.EachRecord(func(record *kgo.Record) {
			if err := processRecord(ctx, record, rdb, logger); err != nil {
				logger.Error("failed to process record",
					zap.String("topic", record.Topic),
					zap.Int32("partition", record.Partition),
					zap.Int64("offset", record.Offset),
					zap.Error(err),
				)
				// Do not mark as processed — will be retried
				return
			}

			// Mark record as processed — offset will be committed
			// Only mark after successful processing to avoid data loss
			client.MarkCommitRecords(record)
		})
	}
}

// processRecord deserializes the event, enriches it with Redis, and logs the result
func processRecord(
	ctx context.Context,
	record *kgo.Record,
	rdb *redis.Client,
	logger *zap.Logger,
) error {
	// Deserialize the event from JSON
	var event EndpointEvent
	if err := json.Unmarshal(record.Value, &event); err != nil {
		return fmt.Errorf("failed to unmarshal event: %w", err)
	}

	// Look up tenant metadata from Redis
	// Key format: tenant:{tenant_id}
	redisKey := fmt.Sprintf("tenant:%s", event.TenantID)
	metadataJSON, err := rdb.Get(ctx, redisKey).Result()
	if err != nil {
		return fmt.Errorf("failed to get tenant metadata from redis: %w", err)
	}

	// Deserialize tenant metadata
	var metadata TenantMetadata
	if err := json.Unmarshal([]byte(metadataJSON), &metadata); err != nil {
		return fmt.Errorf("failed to unmarshal tenant metadata: %w", err)
	}

	// Build enriched event — original event + tenant context from Redis
	enriched := EnrichedEvent{
		EndpointEvent: event,
		Tier:          metadata.Tier,
		Region:        metadata.Region,
	}

	// Log the enriched event — in production this would be sent downstream
	logger.Info("event processed",
		zap.String("tenant", enriched.TenantID),
		zap.String("endpoint", enriched.EndpointID),
		zap.String("type", enriched.EventType),
		zap.String("severity", enriched.Severity),
		zap.String("tier", enriched.Tier),
		zap.String("region", enriched.Region),
		zap.Int32("partition", record.Partition),
		zap.Int64("offset", record.Offset),
	)

	return nil
}
