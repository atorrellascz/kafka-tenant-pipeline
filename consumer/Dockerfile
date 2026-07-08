# consumer/Dockerfile
# Same multi-stage pattern as producer

# Stage 1 — Build
FROM golang:1.26-alpine AS builder

WORKDIR /app

COPY go.mod go.sum ./
RUN go mod download

COPY consumer/ ./consumer/

RUN CGO_ENABLED=0 GOOS=linux go build \
    -o /consumer \
    github.com/atorrellascz/kafka-tenant-pipeline/consumer

# Stage 2 — Run
FROM scratch

COPY --from=builder /consumer /consumer

ENTRYPOINT ["/consumer"]