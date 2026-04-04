# ── Stage 1: Build ──────────────────────────────────────────
FROM golang:1.23-alpine AS builder

RUN apk add --no-cache git

WORKDIR /src

# Cache module downloads
COPY go.mod ./
RUN go mod download

# Copy source and build
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -mod=mod -ldflags="-s -w" -o /redis-clone .

# ── Stage 2: Runtime ───────────────────────────────────────
FROM alpine:3.20

RUN adduser -D -u 1000 appuser

COPY --from=builder /redis-clone /usr/local/bin/redis-clone

RUN mkdir -p /data && chown appuser:appuser /data
WORKDIR /data
USER appuser

EXPOSE 6380

ENTRYPOINT ["redis-clone"]
CMD ["-port", "6380", "-appendonly=true", "-aof", "/data/appendonly.aof", "-aof-sync", "everysec"]
