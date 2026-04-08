#!/usr/bin/env bash
# ─────────────────────────────────────────────────────────────
#  Redis-Clone Feature Demo
#  Starts the server, walks through every feature, then cleans up.
#  Usage:  ./demo.sh              (build + run locally)
#          ./demo.sh --docker     (run via Docker)
# ─────────────────────────────────────────────────────────────
set -euo pipefail

PORT=6380
CLI="redis-cli -p $PORT"
SERVER_PID=""
DOCKER_MODE=false
CONTAINER_NAME="redis-clone-demo"
PASS=0
FAIL=0
TOTAL=0

# ── Colours ────────────────────────────────────────────────
RED='\033[0;31m'
GREEN='\033[0;32m'
CYAN='\033[0;36m'
YELLOW='\033[1;33m'
BOLD='\033[1m'
NC='\033[0m' # No Colour

# ── Helpers ────────────────────────────────────────────────
banner() { printf "\n${CYAN}${BOLD}━━━ %s ━━━${NC}\n" "$1"; }
step()   { printf "  ${YELLOW}▸${NC} %s ... " "$1"; }

assert_eq() {
    local label="$1" got="$2" want="$3"
    TOTAL=$((TOTAL + 1))
    if [[ "$got" == "$want" ]]; then
        PASS=$((PASS + 1))
        printf "${GREEN}✔ PASS${NC}  %s\n" "$label"
    else
        FAIL=$((FAIL + 1))
        printf "${RED}✘ FAIL${NC}  %s  (want '%s', got '%s')\n" "$label" "$want" "$got"
    fi
}

assert_contains() {
    local label="$1" got="$2" want="$3"
    TOTAL=$((TOTAL + 1))
    if [[ "$got" == *"$want"* ]]; then
        PASS=$((PASS + 1))
        printf "${GREEN}✔ PASS${NC}  %s\n" "$label"
    else
        FAIL=$((FAIL + 1))
        printf "${RED}✘ FAIL${NC}  %s  (output does not contain '%s')\n" "$label" "$want"
    fi
}

assert_not_eq() {
    local label="$1" got="$2" reject="$3"
    TOTAL=$((TOTAL + 1))
    if [[ "$got" != "$reject" ]]; then
        PASS=$((PASS + 1))
        printf "${GREEN}✔ PASS${NC}  %s\n" "$label"
    else
        FAIL=$((FAIL + 1))
        printf "${RED}✘ FAIL${NC}  %s  (got unexpected '%s')\n" "$label" "$reject"
    fi
}

cleanup() {
    printf "\n${CYAN}Cleaning up...${NC}\n"
    if $DOCKER_MODE; then
        docker stop "$CONTAINER_NAME" >/dev/null 2>&1 || true
    elif [[ -n "$SERVER_PID" ]]; then
        kill "$SERVER_PID" 2>/dev/null || true
        wait "$SERVER_PID" 2>/dev/null || true
    fi
    rm -f appendonly.aof redis-clone
    printf "${CYAN}Done.${NC}\n"
}
trap cleanup EXIT

# ── Parse args ─────────────────────────────────────────────
if [[ "${1:-}" == "--docker" ]]; then
    DOCKER_MODE=true
fi

# ── Pre-flight checks ─────────────────────────────────────
if ! command -v redis-cli &>/dev/null; then
    printf "${RED}Error: redis-cli is not installed.${NC}\n"
    printf "Install it:  sudo apt install redis-tools   (Debian/Ubuntu)\n"
    printf "             brew install redis              (macOS)\n"
    exit 1
fi

# ── Start Server ───────────────────────────────────────────
banner "Starting Redis-Clone Server"

if $DOCKER_MODE; then
    if ! command -v docker &>/dev/null; then
        printf "${RED}Error: docker is not installed.${NC}\n"; exit 1
    fi
    docker stop "$CONTAINER_NAME" >/dev/null 2>&1 || true
    docker run --rm -d -p "$PORT:$PORT" --name "$CONTAINER_NAME" redis-clone:latest >/dev/null 2>&1 \
        || { printf "${RED}Docker image 'redis-clone:latest' not found. Run 'make docker-build' first.${NC}\n"; exit 1; }
    printf "  Server running in Docker container '%s' on port %s\n" "$CONTAINER_NAME" "$PORT"
else
    printf "  Building binary...\n"
    go build -mod=mod -o redis-clone . 2>&1
    ./redis-clone -port "$PORT" -appendonly=false &
    SERVER_PID=$!
    printf "  Server PID %s on port %s\n" "$SERVER_PID" "$PORT"
fi

# Wait for the server to be ready
for i in $(seq 1 30); do
    if $CLI PING >/dev/null 2>&1; then break; fi
    sleep 0.1
done

# Final readiness check
if ! $CLI PING >/dev/null 2>&1; then
    printf "${RED}Server failed to start.${NC}\n"; exit 1
fi

# Clean slate
$CLI FLUSHDB >/dev/null 2>&1

# ═══════════════════════════════════════════════════════════
#  FEATURE TESTS
# ═══════════════════════════════════════════════════════════

# ── 1. Connection ──────────────────────────────────────────
banner "1. Connection Commands"

out=$($CLI PING)
assert_eq "PING → PONG" "$out" "PONG"

out=$($CLI ECHO "hello world")
assert_eq "ECHO hello world" "$out" "hello world"

# ── 2. Strings ─────────────────────────────────────────────
banner "2. String Commands"

out=$($CLI SET mykey myvalue)
assert_eq "SET mykey myvalue" "$out" "OK"

out=$($CLI GET mykey)
assert_eq "GET mykey" "$out" "myvalue"

out=$($CLI APPEND mykey "123")
assert_eq "APPEND mykey 123 → length 10" "$out" "10"

out=$($CLI GET mykey)
assert_eq "GET after APPEND" "$out" "myvalue123"

out=$($CLI SET counter 10)
assert_eq "SET counter 10" "$out" "OK"

out=$($CLI INCR counter)
assert_eq "INCR counter → 11" "$out" "11"

out=$($CLI DECR counter)
assert_eq "DECR counter → 10" "$out" "10"

out=$($CLI INCRBY counter 5)
assert_eq "INCRBY counter 5 → 15" "$out" "15"

out=$($CLI DECRBY counter 3)
assert_eq "DECRBY counter 3 → 12" "$out" "12"

$CLI MSET k1 v1 k2 v2 k3 v3 >/dev/null
out=$($CLI MGET k1 k2 k3)
assert_contains "MSET + MGET k1 k2 k3" "$out" "v1"
assert_contains "MSET + MGET k1 k2 k3" "$out" "v2"
assert_contains "MSET + MGET k1 k2 k3" "$out" "v3"

# ── 3. SET options (NX, XX, EX) ───────────────────────────
banner "3. SET Options (NX / XX / EX)"

out=$($CLI SET nxkey "first" NX)
assert_eq "SET nxkey NX (new key)" "$out" "OK"

out=$($CLI SET nxkey "second" NX)
assert_eq "SET nxkey NX (existing key → nil)" "$out" ""

out=$($CLI SET xxkey "first" XX)
assert_eq "SET xxkey XX (missing key → nil)" "$out" ""

$CLI SET xxkey "first" >/dev/null
out=$($CLI SET xxkey "second" XX)
assert_eq "SET xxkey XX (existing key)" "$out" "OK"

out=$($CLI GET xxkey)
assert_eq "GET xxkey after XX update" "$out" "second"

$CLI SET exkey "temp" EX 1 >/dev/null
out=$($CLI GET exkey)
assert_eq "SET exkey EX 1 → readable immediately" "$out" "temp"

sleep 1.2
out=$($CLI GET exkey)
assert_eq "GET exkey after expiry → nil" "$out" ""

# ── 4. Key Management ─────────────────────────────────────
banner "4. Key Management"

out=$($CLI EXISTS mykey)
assert_eq "EXISTS mykey → 1" "$out" "1"

out=$($CLI EXISTS nosuchkey)
assert_eq "EXISTS nosuchkey → 0" "$out" "0"

out=$($CLI TYPE mykey)
assert_eq "TYPE mykey → string" "$out" "string"

out=$($CLI DEL mykey)
assert_eq "DEL mykey → 1" "$out" "1"

out=$($CLI GET mykey)
assert_eq "GET deleted key → nil" "$out" ""

$CLI SET a 1 >/dev/null
$CLI SET b 2 >/dev/null
out=$($CLI KEYS "*")
assert_contains "KEYS * contains 'a'" "$out" "a"
assert_contains "KEYS * contains 'b'" "$out" "b"

$CLI SET rename_src hello >/dev/null
$CLI RENAME rename_src rename_dst >/dev/null
out=$($CLI GET rename_dst)
assert_eq "RENAME rename_src → rename_dst" "$out" "hello"

out=$($CLI EXISTS rename_src)
assert_eq "Old key gone after RENAME" "$out" "0"

# ── 5. TTL / Expire / Persist ─────────────────────────────
banner "5. TTL / Expire / Persist"

$CLI SET ttlkey "data" >/dev/null
$CLI EXPIRE ttlkey 10 >/dev/null
out=$($CLI TTL ttlkey)
assert_not_eq "TTL ttlkey > 0" "$out" "-1"
assert_not_eq "TTL ttlkey > 0" "$out" "-2"

$CLI PEXPIRE ttlkey 20000 >/dev/null
out=$($CLI PTTL ttlkey)
assert_not_eq "PTTL ttlkey > 0" "$out" "-1"

$CLI PERSIST ttlkey >/dev/null
out=$($CLI TTL ttlkey)
assert_eq "PERSIST removes TTL → -1" "$out" "-1"

# ── 6. Lists ──────────────────────────────────────────────
banner "6. List Commands"

$CLI DEL mylist >/dev/null 2>&1
out=$($CLI LPUSH mylist a b c)
assert_eq "LPUSH mylist a b c → 3" "$out" "3"

out=$($CLI RPUSH mylist d e)
assert_eq "RPUSH mylist d e → 5" "$out" "5"

out=$($CLI LLEN mylist)
assert_eq "LLEN mylist → 5" "$out" "5"

out=$($CLI LPOP mylist)
assert_eq "LPOP mylist → c" "$out" "c"

out=$($CLI RPOP mylist)
assert_eq "RPOP mylist → e" "$out" "e"

out=$($CLI LRANGE mylist 0 -1)
assert_contains "LRANGE 0 -1 contains 'b'" "$out" "b"
assert_contains "LRANGE 0 -1 contains 'a'" "$out" "a"
assert_contains "LRANGE 0 -1 contains 'd'" "$out" "d"

out=$($CLI TYPE mylist)
assert_eq "TYPE mylist → list" "$out" "list"

# ── 7. Sets ───────────────────────────────────────────────
banner "7. Set Commands"

$CLI DEL myset >/dev/null 2>&1
out=$($CLI SADD myset x y z)
assert_eq "SADD myset x y z → 3" "$out" "3"

out=$($CLI SCARD myset)
assert_eq "SCARD myset → 3" "$out" "3"

out=$($CLI SISMEMBER myset y)
assert_eq "SISMEMBER myset y → 1" "$out" "1"

out=$($CLI SISMEMBER myset missing)
assert_eq "SISMEMBER myset missing → 0" "$out" "0"

out=$($CLI SREM myset z)
assert_eq "SREM myset z → 1" "$out" "1"

out=$($CLI SCARD myset)
assert_eq "SCARD after SREM → 2" "$out" "2"

out=$($CLI SMEMBERS myset)
assert_contains "SMEMBERS contains 'x'" "$out" "x"
assert_contains "SMEMBERS contains 'y'" "$out" "y"

out=$($CLI TYPE myset)
assert_eq "TYPE myset → set" "$out" "set"

# ── 8. Hashes ─────────────────────────────────────────────
banner "8. Hash Commands"

$CLI DEL myhash >/dev/null 2>&1
out=$($CLI HSET myhash name Anuj role engineer lang Go)
assert_eq "HSET 3 fields → 3" "$out" "3"

out=$($CLI HGET myhash name)
assert_eq "HGET myhash name → Anuj" "$out" "Anuj"

out=$($CLI HLEN myhash)
assert_eq "HLEN myhash → 3" "$out" "3"

out=$($CLI HEXISTS myhash role)
assert_eq "HEXISTS myhash role → 1" "$out" "1"

out=$($CLI HEXISTS myhash missing)
assert_eq "HEXISTS myhash missing → 0" "$out" "0"

out=$($CLI HDEL myhash lang)
assert_eq "HDEL myhash lang → 1" "$out" "1"

out=$($CLI HLEN myhash)
assert_eq "HLEN after HDEL → 2" "$out" "2"

out=$($CLI HGETALL myhash)
assert_contains "HGETALL contains 'name'" "$out" "name"
assert_contains "HGETALL contains 'Anuj'" "$out" "Anuj"

out=$($CLI TYPE myhash)
assert_eq "TYPE myhash → hash" "$out" "hash"

# ── 9. Transactions (MULTI/EXEC/DISCARD) ──────────────────
banner "9. Transactions (MULTI / EXEC / DISCARD)"

out=$($CLI <<'EOF'
MULTI
SET tx1 hello
SET tx2 world
EXEC
EOF
)
assert_contains "MULTI/EXEC returns OK" "$out" "OK"

out=$($CLI GET tx1)
assert_eq "GET tx1 after EXEC → hello" "$out" "hello"

out=$($CLI GET tx2)
assert_eq "GET tx2 after EXEC → world" "$out" "world"

out=$($CLI <<'EOF'
MULTI
SET discard_key oops
DISCARD
EOF
)
assert_contains "DISCARD returns OK" "$out" "OK"

out=$($CLI GET discard_key)
assert_eq "GET discard_key after DISCARD → nil" "$out" ""

# ── 10. Pub/Sub ───────────────────────────────────────────
banner "10. Pub/Sub"

# Start a subscriber in the background, capture a few lines
SUB_LOG=$(mktemp)
$CLI SUBSCRIBE demochan > "$SUB_LOG" 2>&1 &
SUB_PID=$!
sleep 0.3

# Publish a message
out=$($CLI PUBLISH demochan "hello from demo")
assert_eq "PUBLISH demochan → 1 receiver" "$out" "1"

sleep 0.3
kill "$SUB_PID" 2>/dev/null || true
wait "$SUB_PID" 2>/dev/null || true

sub_output=$(cat "$SUB_LOG")
assert_contains "Subscriber received message" "$sub_output" "hello from demo"
rm -f "$SUB_LOG"

# ── 11. Server Commands ──────────────────────────────────
banner "11. Server Commands"

out=$($CLI DBSIZE)
assert_not_eq "DBSIZE > 0" "$out" "0"

out=$($CLI INFO)
assert_contains "INFO contains redis_version" "$out" "redis_version"

out=$($CLI CONFIG GET port)
# CONFIG GET is a stub — just verify it does not error
TOTAL=$((TOTAL + 1))
if [[ "$out" != *"ERR"* ]]; then
    PASS=$((PASS + 1))
    printf "${GREEN}✔ PASS${NC}  CONFIG GET port (no error)\n"
else
    FAIL=$((FAIL + 1))
    printf "${RED}✘ FAIL${NC}  CONFIG GET port returned error\n"
fi

out=$($CLI FLUSHDB)
assert_eq "FLUSHDB → OK" "$out" "OK"

out=$($CLI DBSIZE)
assert_eq "DBSIZE after FLUSHDB → 0" "$out" "0"

# ═══════════════════════════════════════════════════════════
#  SUMMARY
# ═══════════════════════════════════════════════════════════
banner "Results"
printf "\n  ${BOLD}Total: %d${NC}  |  ${GREEN}Passed: %d${NC}  |  ${RED}Failed: %d${NC}\n\n" "$TOTAL" "$PASS" "$FAIL"

if [[ $FAIL -gt 0 ]]; then
    printf "  ${RED}Some tests failed!${NC}\n\n"
    exit 1
else
    printf "  ${GREEN}All features working! 🎉${NC}\n\n"
    exit 0
fi
