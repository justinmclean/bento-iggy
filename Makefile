up:
	docker compose up -d
	@for name in bento-iggy bento-iggy-tls; do \
		for try in $$(seq 60); do \
			docker logs $$name 2>&1 | grep -q "server client listeners started" && continue 2; \
			sleep 1; \
		done; \
		echo "$$name did not start"; exit 1; \
	done

down:
	docker compose down

build:
	go build ./...

binary:
	go build -o bento-iggy ./cmd/bento-iggy

test:
	go test ./...

test_integration:
	go test -v -race -timeout 5m -run '^TestIntegration' ./iggy

test_restart:
	go test -v -race -timeout 5m -run TestServerRestart ./iggy

vet:
	go vet ./...

lint:
	golangci-lint run --config .golangci.yml

check: vet lint

.PHONY: up down build binary test test_integration test_restart vet lint check
