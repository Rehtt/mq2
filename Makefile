MODULE   := github.com/Rehtt/mq2
BIN_DIR  := bin
SERVER   := $(BIN_DIR)/mq-server
EXAMPLE  := $(BIN_DIR)/mq-example

PROTO_SRC      := proto/mq/mq.proto
PROTO_OUT      := api/mq
PROTO_INT_SRC  := proto/internal/persist.proto
PROTO_CLU_SRC  := proto/internal/command.proto

.PHONY: all build server example proto proto-internal proto-cluster clean run stop tidy vet test fmt lint

all: proto build

# ─── Build ───────────────────────────────────────────────────────────────────

build: server example

server:
	@mkdir -p $(BIN_DIR)
	go build -o $(SERVER) ./cmd/server/

example:
	@mkdir -p $(BIN_DIR)
	go build -o $(EXAMPLE) ./cmd/example/

# ─── Protobuf ────────────────────────────────────────────────────────────────

proto: proto-internal proto-cluster
	protoc \
		--go_out=. --go_opt=module=$(MODULE) \
		--go-grpc_out=. --go-grpc_opt=module=$(MODULE) \
		$(PROTO_SRC)

proto-internal:
	protoc \
		--go_out=. --go_opt=module=$(MODULE) \
		$(PROTO_INT_SRC)

proto-cluster:
	protoc \
		--go_out=. --go_opt=module=$(MODULE) \
		$(PROTO_CLU_SRC)

# ─── Run / Stop ──────────────────────────────────────────────────────────────

run: server
	@lsof -ti :9090 | xargs -r kill -9 2>/dev/null; sleep 0.3
	$(SERVER)

stop:
	@lsof -ti :9090 | xargs -r kill -9 2>/dev/null && echo "stopped" || echo "not running"

# ─── Quality ─────────────────────────────────────────────────────────────────

fmt:
	gofmt -w .

vet:
	go vet ./...

lint:
	@files="$$(gofmt -l .)"; result=$$?; \
	if [ -n "$$files" ]; then printf '%s\n' "$$files"; exit 1; fi; \
	exit $$result
	golangci-lint run ./...

test:
	go test -v -race ./...

# ─── Deps ────────────────────────────────────────────────────────────────────

tidy:
	go mod tidy

# ─── Clean ───────────────────────────────────────────────────────────────────

clean:
	rm -rf $(BIN_DIR)
