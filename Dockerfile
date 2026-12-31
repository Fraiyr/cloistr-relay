# Build stage
FROM golang:1.27-alpine AS builder

# Install build dependencies
RUN apk add --no-cache git ca-certificates

WORKDIR /build

# Copy all source files
COPY go.mod ./
COPY third_party/ third_party/
COPY cmd/ cmd/
COPY internal/ internal/
COPY web/ web/

ARG VERSION=dev

# Download dependencies, generate go.sum and build the binary.
# The CI builder (kaniko) stores what every RUN leaves behind, also in stages
# that are thrown away. So the Go build cache and the downloaded modules are
# deleted in the same RUN.
RUN export GOCACHE=/tmp/go-build && \
    go mod tidy && \
    CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build \
    -ldflags "-X git.aegis-hq.xyz/coldforge/cloistr-relay/internal/relay.Version=${VERSION}" \
    -o relay ./cmd/relay && \
    rm -rf "$GOCACHE" "$(go env GOMODCACHE)"

# Test stage (unit tests only - integration tests run externally)
FROM golang:1.27-alpine AS test

# Install test dependencies
RUN apk add --no-cache git ca-certificates

WORKDIR /build

# Copy source files (tests/ excluded via .dockerignore - run externally)
COPY go.mod ./
COPY third_party/ third_party/
COPY cmd/ cmd/
COPY internal/ internal/
COPY web/ web/

# Download dependencies
RUN go mod tidy

# Run unit tests
CMD ["go", "test", "-v", "-p", "1", "./internal/...", "./cmd/..."]

# Runtime stage
FROM alpine:latest

# Install runtime dependencies
RUN apk add --no-cache ca-certificates

WORKDIR /app

# Copy binary from builder
COPY --from=builder /build/relay .

# Health check
HEALTHCHECK --interval=30s --timeout=10s --start-period=5s --retries=3 \
    CMD wget -q --spider http://localhost:3334 || exit 1

# Default port for Nostr relay
EXPOSE 3334

# Run the relay
ENTRYPOINT ["./relay"]
