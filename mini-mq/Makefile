.PHONY: build run-broker test bench fmt vet tidy clean

build: ## compile broker and client into ./bin
	go build -o bin/broker ./cmd/broker
	go build -o bin/client ./cmd/client

run-broker: ## run the broker (default :9000)
	go run ./cmd/broker

test: ## run all tests with the race detector
	go test -race ./...

bench: ## run benchmarks
	go test -bench=. -benchmem ./...

fmt: ## format all code
	gofmt -w .

vet: ## run go vet
	go vet ./...

tidy: ## tidy go.mod
	go mod tidy

clean: ## remove build artifacts
	rm -rf bin
