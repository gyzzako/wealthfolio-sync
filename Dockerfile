FROM golang:1.22-alpine AS builder

WORKDIR /app

# Install git to fetch dependencies
RUN apk add --no-cache git

# Copy module files
COPY go.mod go.sum ./
RUN go mod download

# Copy source
COPY . .

# Build
RUN CGO_ENABLED=0 go build -o wealthfolio-sync ./cmd/wealthfolio-sync

# Runtime image
FROM alpine:latest

WORKDIR /app

COPY --from=builder /app/wealthfolio-sync .

# Create non-root user and config directory (as root)
RUN addgroup -S app && adduser -S app -G app && mkdir -p /data && chown -R app:app /data
USER app
ENV DATA_DIR=/data

# Expose port
EXPOSE 8080

VOLUME /data

ENTRYPOINT ["/app/wealthfolio-sync"]
