# producer/Dockerfile
# Multi-stage build — keeps the final image small
# Stage 1: build the binary
# Stage 2: copy only the binary into a minimal image

# Stage 1 — Build
FROM golang:1.26-alpine AS builder

# Set working directory inside the build container
WORKDIR /app

# Copy go.mod and go.sum first — Docker caches this layer
# Only re-downloads dependencies if go.mod changes
COPY go.mod go.sum ./
RUN go mod download

# Copy source code
COPY producer/ ./producer/

# Build the binary — CGO disabled for a fully static binary
# This means the binary runs in any Linux container without libc
RUN CGO_ENABLED=0 GOOS=linux go build \
    -o /producer \
    github.com/atorrellascz/kafka-tenant-pipeline/producer

# Stage 2 — Run
# scratch is an empty image — no shell, no OS, just the binary
# Results in the smallest possible image (~10MB vs ~300MB with full Go image)
FROM scratch

# Copy the binary from the builder stage
COPY --from=builder /producer /producer

# Run the binary
ENTRYPOINT ["/producer"]