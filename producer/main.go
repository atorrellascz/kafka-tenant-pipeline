// Generates fake endpoint telemetry events and publishes them to Kafka
// Simulates three tenants producing events at different rates
// Uses franz-go as the Kafka client — modern, performant, pure Go

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.uber.org/zap"
)

// EndpointEvent represents a security telemetry event from an endpoint
// This is the core data structure flowing through the pipeline
type EndpointEvent struct {
	TenantID   string    `json:"tenant_id"`
	EndpointID string    `json:"endpoint_id"`
	EventType  string    `json:"event_type"` // process_start, network_conn, file_write
	Severity   string    `json:"severity"`   // low, medium, high, critical
	Timestamp  time.Time `json:"timestamp"`
}

// tenantConfig holds the configuration for each tenant producer
type tenantConfig struct {
	tenantID     string
	topic        string
	eventsPerSec int
}

var (
	// Event types that simulate real endpoint telemetry
	eventTypes = []string{
		"process_start",
		"network_connection",
		"file_write",
		"registry_change",
		"dns_query",
	}

	// Severity levels weighted toward low/medium — critical events are rare
	severities = []string{
		"low", "low", "low",
		"medium", "medium",
		"high",
		"critical",
	}

	// Three tenants with different event rates
	// tenant-abc and tenant-def are enterprise — higher rate
	// tenant-xyz is SMB — lower rate
	tenants = []tenantConfig{
		{tenantID: "abc", topic: "tenant-abc-events", eventsPerSec: 5},
		{tenantID: "xyz", topic: "tenant-xyz-events", eventsPerSec: 2},
		{tenantID: "def", topic: "tenant-def-events", eventsPerSec: 5},
	}
)

func main() {
	// Initialize structured logger — JSON format for production readability
	logger, _ := zap.NewProduction()
	defer logger.Sync()

	// Get Kafka broker address from environment variable
	// Default to Strimzi service DNS name inside Kubernetes
	broker := os.Getenv("KAFKA_BROKER")
	if broker == "" {
		broker = "kafka-tenant-pipeline-kafka-bootstrap.kafka.svc.cluster.local:9092"
	}

	logger.Info("starting producer",
		zap.String("broker", broker),
		zap.Int("tenants", len(tenants)),
	)

	// Create Kafka client
	// kgo.SeedBrokers tells the client where to connect initially
	// The client will discover the full cluster topology automatically
	client, err := kgo.NewClient(
		kgo.SeedBrokers(broker),
		// RequiredAcks — wait for all ISR to acknowledge before confirming
		// This is acks=all — maximum durability, no message loss
		kgo.RequiredAcks(kgo.AllISRAcks()),
		// Retry up to 5 times on transient failures
		kgo.RecordRetries(5),
	)
	if err != nil {
		logger.Fatal("failed to create kafka client", zap.Error(err))
	}
	defer client.Close()

	ctx := context.Background()

	// Start one goroutine per tenant — each produces at its own rate
	// This simulates real multi-tenant traffic patterns
	done := make(chan struct{})
	for _, tenant := range tenants {
		go produceTenantEvents(ctx, client, logger, tenant, done)
	}

	// Block forever — producer runs until killed
	<-done
}

// produceTenantEvents generates and publishes events for a single tenant
// Runs as a goroutine — one per tenant
func produceTenantEvents(
	ctx context.Context,
	client *kgo.Client,
	logger *zap.Logger,
	tenant tenantConfig,
	done chan struct{},
) {
	// Calculate sleep interval between events based on desired rate
	interval := time.Second / time.Duration(tenant.eventsPerSec)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	// Counter for generating unique endpoint IDs per tenant
	endpointCount := 10

	logger.Info("starting tenant producer",
		zap.String("tenant", tenant.tenantID),
		zap.Int("events_per_sec", tenant.eventsPerSec),
		zap.String("topic", tenant.topic),
	)

	for range ticker.C {
		// Generate a fake endpoint event
		event := EndpointEvent{
			TenantID: tenant.tenantID,
			// Rotate through endpoints — simulates multiple endpoints per tenant
			EndpointID: fmt.Sprintf("%s-endpoint-%d",
				tenant.tenantID,
				rand.Intn(endpointCount),
			),
			EventType: eventTypes[rand.Intn(len(eventTypes))],
			Severity:  severities[rand.Intn(len(severities))],
			Timestamp: time.Now().UTC(),
		}

		// Serialize event to JSON
		payload, err := json.Marshal(event)
		if err != nil {
			logger.Error("failed to marshal event", zap.Error(err))
			continue
		}

		// Produce to Kafka
		// Key is EndpointID — same endpoint always goes to same partition
		// This guarantees ordered processing per endpoint
		record := &kgo.Record{
			Topic: tenant.topic,
			Key:   []byte(event.EndpointID),
			Value: payload,
		}

		// ProduceSync waits for broker acknowledgment before returning
		// With AllISRAcks this means all in-sync replicas confirmed the write
		results := client.ProduceSync(ctx, record)
		if err := results.FirstErr(); err != nil {
			logger.Error("failed to produce event",
				zap.String("tenant", tenant.tenantID),
				zap.Error(err),
			)
			continue
		}

		logger.Info("event produced",
			zap.String("tenant", tenant.tenantID),
			zap.String("endpoint", event.EndpointID),
			zap.String("type", event.EventType),
			zap.String("severity", event.Severity),
		)
	}
}
