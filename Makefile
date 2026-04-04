# ──────────────────────────────────────────────────────────────
#  Redis-Clone Makefile
# ──────────────────────────────────────────────────────────────
APP_NAME   := redis-clone
GO         := go
GOFLAGS    := -mod=mod
DOCKER_IMG := redis-clone
DOCKER_TAG := latest

.PHONY: all build run test test-race test-cover lint clean docker-build docker-run docker-stop demo help

## Default: build the binary
all: build

## ── Build ──────────────────────────────────────────────────
build: ## Compile the binary
	$(GO) build $(GOFLAGS) -o $(APP_NAME) .

## ── Run ────────────────────────────────────────────────────
run: build ## Build and run the server (port 6380)
	./$(APP_NAME)

run-no-aof: build ## Run without AOF persistence
	./$(APP_NAME) -appendonly=false

## ── Test ───────────────────────────────────────────────────
test: ## Run all tests
	$(GO) test $(GOFLAGS) ./... -v

test-race: ## Run all tests with the race detector
	$(GO) test $(GOFLAGS) ./... -race -v

test-cover: ## Run tests with coverage report
	$(GO) test $(GOFLAGS) ./... -coverprofile=coverage.out -v
	$(GO) tool cover -func=coverage.out
	@echo ""
	@echo "HTML report: go tool cover -html=coverage.out -o coverage.html"

test-short: ## Run tests in short mode (skip long-running tests)
	$(GO) test $(GOFLAGS) ./... -short -v

## ── Lint / Vet ─────────────────────────────────────────────
vet: ## Run go vet
	$(GO) vet $(GOFLAGS) ./...

lint: vet ## Run go vet (add golangci-lint here if installed)
	@command -v golangci-lint >/dev/null 2>&1 && golangci-lint run ./... || echo "golangci-lint not installed, skipping (go vet passed)"

## ── Docker ─────────────────────────────────────────────────
docker-build: ## Build Docker image
	docker build -t $(DOCKER_IMG):$(DOCKER_TAG) .

docker-run: ## Run container (foreground, port 6380)
	docker run --rm -p 6380:6380 --name $(APP_NAME) $(DOCKER_IMG):$(DOCKER_TAG)

docker-stop: ## Stop the running container
	docker stop $(APP_NAME) 2>/dev/null || true

## ── Docker Compose ─────────────────────────────────────────
compose-up: ## Start services via docker compose
	docker compose up -d

compose-down: ## Stop services via docker compose
	docker compose down

compose-logs: ## Tail logs from docker compose
	docker compose logs -f

compose-test: ## Run tests inside a container
	docker compose run --rm --no-deps redis-clone-test

## ── Demo ───────────────────────────────────────────────────
demo: ## Run interactive feature demo (requires redis-cli)
	@./demo.sh

demo-docker: ## Run feature demo against Docker container
	@./demo.sh --docker

## ── Clean ──────────────────────────────────────────────────
clean: ## Remove binary and generated files
	rm -f $(APP_NAME) coverage.out coverage.html appendonly.aof

## ── Help ───────────────────────────────────────────────────
help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-16s\033[0m %s\n", $$1, $$2}'
