# Redis Clone

A Redis-compatible in-memory key-value store built from scratch in Go. Implements the Redis Serialization Protocol (RESP2), a sharded concurrent data store with TTL-based expiration, AOF persistence, Pub/Sub messaging, and transaction support.

Fully compatible with `redis-cli` and any RESP2-compliant Redis client.

---

## Features

### Protocol and Networking
- **Full RESP2 protocol** implementation (serialization + deserialization)
- **Inline command** support (raw `PING\r\n` style)
- **TCP server** with goroutine-per-connection concurrency model
- **Graceful shutdown** with SIGINT/SIGTERM signal handling

### Data Structures
- **Strings** — GET, SET (with EX/PX/NX/XX), MGET, MSET, APPEND, INCR, DECR, INCRBY, DECRBY
- **Lists** — LPUSH, RPUSH, LPOP, RPOP, LRANGE, LLEN
- **Sets** — SADD, SREM, SMEMBERS, SISMEMBER, SCARD
- **Hashes** — HSET, HGET, HDEL, HGETALL, HEXISTS, HLEN

### Key Management
- DEL, EXISTS, TYPE, KEYS (with glob patterns), RENAME
- **TTL-based expiration**: EXPIRE, PEXPIRE, TTL, PTTL, PERSIST
- **Dual expiration strategy**: lazy expiration on read + active background sampling (Redis-style probabilistic expiry)

### Persistence
- **Append-Only File (AOF)** with configurable fsync policies:
  - `always` — fsync after every write (safest)
  - `everysec` — fsync once per second (recommended)
  - `no` — let the OS decide (fastest)
- Full **AOF replay** on startup to restore state from disk

### Pub/Sub
- SUBSCRIBE, UNSUBSCRIBE, PUBLISH
- Dedicated message forwarding goroutine per subscriber
- Non-blocking publisher (slow subscribers are dropped, not stalled)

### Transactions
- MULTI, EXEC, DISCARD
- Command queuing with atomic execution

### Server
- PING, ECHO, QUIT, COMMAND
- DBSIZE, FLUSHDB, INFO, CONFIG

---

## Architecture

```
.
├── main.go              # Entry point, CLI flags, signal handling
├── Makefile             # Build, test, docker shortcuts
├── Dockerfile           # Multi-stage build (builder + alpine runtime)
├── docker-compose.yml   # One-command orchestration
├── resp/
│   ├── resp.go          # RESP types, Value struct, Marshal/Unmarshal
│   ├── reader.go        # Streaming RESP protocol reader
│   ├── writer.go        # RESP protocol writer
│   └── resp_test.go     # Protocol round-trip tests
├── store/
│   ├── store.go         # Sharded concurrent map, all data operations
│   ├── errors.go        # Shared error types
│   └── store_test.go    # Store unit tests
├── server/
│   ├── server.go        # TCP server, command registry, all handlers
│   └── server_test.go   # Integration tests (real TCP connections)
├── aof/
│   └── aof.go           # Append-only file persistence
└── pubsub/
    ├── pubsub.go        # Pub/Sub broker, channels, subscribers
    └── pubsub_test.go   # Pub/Sub concurrency tests
```

### Key Design Decisions

**Sharded Concurrent Store**: The store uses 64 shards with FNV-1a hash distribution. Each shard has its own `sync.RWMutex`, so operations on different keys rarely contend for the same lock. This provides near-linear scalability under concurrent workloads compared to a single global lock.

**Dual Expiration Strategy**: Keys are expired using two complementary mechanisms:
1. **Lazy expiration**: Every read checks if the key has expired and deletes it on the spot (zero cost if not expired).
2. **Active expiration**: A background goroutine samples 20 random keys per shard every 100ms. If >25% of sampled keys are expired, it immediately resamples. This is the same probabilistic approach Redis uses to bound memory usage from expired-but-unread keys.

**Pub/Sub Forwarding**: Each subscribing client gets a dedicated goroutine that reads from a buffered channel and writes to the TCP connection. This decouples publishers from subscribers — a slow subscriber will not block other clients or the publisher.

**AOF Replay Safety**: During AOF replay, mutating commands execute against the store but skip the AOF write-back (via a `replaying` flag) to avoid both infinite recursion and mutex deadlocks.

---

## Quick Start

### Prerequisites

| Tool | Min version | Required for |
|------|-------------|--------------|
| **Go** | 1.21+ | Local build & test |
| **Docker** | 20+ | Containerized build & run |
| **Docker Compose** | v2+ | One-command orchestration |
| **Make** | any | Shortcuts (optional) |

> You only need **one** of the three paths below.

---

### Option 1 — Local (Go installed)

```bash
# Clone
git clone https://github.com/anuj-dhakrey/redis-clone.git
cd redis-clone

# Build
make build            # or: go build -o redis-clone .

# Run (port 6380, AOF enabled)
make run              # or: ./redis-clone

# Run without persistence
make run-no-aof       # or: ./redis-clone -appendonly=false

# Run tests
make test             # or: go test ./... -v

# Run tests with race detector
make test-race        # or: go test ./... -race -v

# Run tests with coverage
make test-cover

# Lint / vet
make lint

# Clean build artifacts
make clean
```

### Option 2 — Docker

```bash
# Build the image
make docker-build     # or: docker build -t redis-clone .

# Run the container (foreground, Ctrl+C to stop)
make docker-run       # or: docker run --rm -p 6380:6380 redis-clone

# Stop the container
make docker-stop      # or: docker stop redis-clone
```

### Option 3 — Docker Compose

```bash
# Start the server in the background
docker compose up -d

# View logs
docker compose logs -f

# Run tests inside a container
docker compose run --rm --no-deps redis-clone-test

# Stop everything
docker compose down
```

Or use the Makefile shortcuts:

```bash
make compose-up       # start
make compose-logs     # tail logs
make compose-test     # run tests in container
make compose-down     # stop
```

---

### CLI Flags

| Flag | Default | Description |
|------|---------|-------------|
| `-port` | `6380` | TCP port to listen on |
| `-appendonly` | `true` | Enable AOF persistence |
| `-aof` | `appendonly.aof` | Path to AOF file |
| `-aof-sync` | `everysec` | Fsync policy: `always`, `everysec`, `no` |

---

### Makefile Targets

Run `make help` to see all targets:

| Target | Description |
|--------|-------------|
| `make build` | Compile the binary |
| `make run` | Build and run the server |
| `make run-no-aof` | Run without AOF persistence |
| `make test` | Run all tests |
| `make test-race` | Run tests with race detector |
| `make test-cover` | Run tests with coverage report |
| `make vet` | Run `go vet` |
| `make lint` | Run vet + golangci-lint (if installed) |
| `make docker-build` | Build Docker image |
| `make docker-run` | Run container on port 6380 |
| `make docker-stop` | Stop the container |
| `make compose-up` | `docker compose up -d` |
| `make compose-down` | `docker compose down` |
| `make compose-logs` | Tail compose logs |
| `make compose-test` | Run tests in a container |
| `make demo` | Run feature demo (local build) |
| `make demo-docker` | Run feature demo (Docker) |
| `make clean` | Remove binary & artifacts |

---

### Feature Demo

Run the interactive demo script to **automatically test all features** — no manual work needed. It starts the server, exercises every command category (strings, lists, sets, hashes, TTL, transactions, pub/sub, server commands), and prints a pass/fail report.

```bash
# Local (builds + runs the server for you)
make demo

# Against a Docker container (image must exist: make docker-build)
make demo-docker

# Or run directly
./demo.sh
./demo.sh --docker
```

Sample output:
```
━━━ 1. Connection Commands ━━━
  ✔ PASS  PING → PONG
  ✔ PASS  ECHO hello world
━━━ 2. String Commands ━━━
  ✔ PASS  SET mykey myvalue
  ✔ PASS  GET mykey
  ...
━━━ Results ━━━
  Total: 65  |  Passed: 65  |  Failed: 0
  All features working! 🎉
```

> **Prerequisite:** `redis-cli` must be installed (`sudo apt install redis-tools` or `brew install redis`).

---

### Connect with redis-cli
```bash
redis-cli -p 6380

127.0.0.1:6380> SET hello world
OK
127.0.0.1:6380> GET hello
"world"
127.0.0.1:6380> LPUSH mylist a b c
(integer) 3
127.0.0.1:6380> LRANGE mylist 0 -1
1) "c"
2) "b"
3) "a"
127.0.0.1:6380> HSET user name "Anuj" role "engineer"
(integer) 2
127.0.0.1:6380> HGETALL user
1) "name"
2) "Anuj"
3) "role"
4) "engineer"
127.0.0.1:6380> MULTI
OK
127.0.0.1:6380(TX)> SET counter 0
QUEUED
127.0.0.1:6380(TX)> INCR counter
QUEUED
127.0.0.1:6380(TX)> EXEC
1) OK
2) (integer) 1
```

In a separate terminal for Pub/Sub:
```bash
# Terminal 1 (subscriber)
redis-cli -p 6380 SUBSCRIBE news

# Terminal 2 (publisher)
redis-cli -p 6380 PUBLISH news "breaking: redis clone works!"
```

---

## Hardest Parts of Building This

### 1. Sharded Concurrent Map with Correct Locking

The biggest challenge was implementing a concurrent data store that handles multiple data types (strings, lists, sets, hashes) while supporting atomic operations like INCR and list mutations. Each shard needs both read and write locks, and operations that span multiple shards (like RENAME) must carefully avoid deadlocks. The key insight was to always release one shard's lock before acquiring another's, accepting the brief window of inconsistency rather than risking deadlock with lock ordering.

### 2. Active Expiration Without Stopping the World

Lazy expiration (check-on-read) is straightforward, but it leaves memory leaks for keys that are set with a TTL and never read again. The active expiry system samples random keys from each shard, and if a high percentage are expired, it aggressively resamples. Getting the sampling rate, threshold, and lock granularity right — so expiry runs fast without adding noticeable latency to normal operations — required careful tuning. The approach mirrors Redis's own probabilistic expiry algorithm documented in the Redis internals.

### 3. RESP Protocol Edge Cases

The RESP protocol looks simple on paper, but correctly handling all edge cases — null bulk strings (`$-1\r\n`), null arrays (`*-1\r\n`), inline commands without RESP framing, nested arrays, and partial reads at the buffer boundary — required meticulous byte-level parsing. The reader needed to handle both RESP-framed and inline commands transparently, which added complexity to the state machine.

### 4. Pub/Sub Message Delivery Without Blocking

The naive approach of writing pub/sub messages in the main read loop does not work — the client is blocked on `reader.Read()` waiting for the next command, so messages pile up in the channel. The solution was a dedicated forwarding goroutine per subscriber that reads from the internal channel and writes to the TCP connection concurrently. Managing the lifecycle of these goroutines (start on subscribe, stop on unsubscribe or disconnect) without leaks or races was tricky.

### 5. AOF Replay Deadlock

During startup, the AOF file is replayed by executing each recorded command against the store. But those command handlers also call `appendAOF()` to persist mutations — which tries to acquire the AOF mutex that `Replay()` already holds. This caused a deadlock that only manifested in the restart path. The fix was a `replaying` flag on the server that suppresses AOF writes during replay.

---

## Supported Commands (40+)

| Category | Commands |
|----------|----------|
| **Connection** | PING, ECHO, QUIT, COMMAND |
| **String** | SET, GET, MSET, MGET, APPEND, INCR, DECR, INCRBY, DECRBY |
| **Key** | DEL, EXISTS, TYPE, KEYS, RENAME, EXPIRE, PEXPIRE, TTL, PTTL, PERSIST |
| **List** | LPUSH, RPUSH, LPOP, RPOP, LRANGE, LLEN |
| **Set** | SADD, SREM, SMEMBERS, SISMEMBER, SCARD |
| **Hash** | HSET, HGET, HDEL, HGETALL, HEXISTS, HLEN |
| **Pub/Sub** | SUBSCRIBE, UNSUBSCRIBE, PUBLISH |
| **Transaction** | MULTI, EXEC, DISCARD |
| **Server** | DBSIZE, FLUSHDB, INFO, CONFIG |

---

## License

MIT
