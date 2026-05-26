.PHONY: run up down test bench produce logs lint load-test trends \
        ready stop-list-add stop-list-list stop-list-remove

COMPOSE = docker compose -f deployments/docker-compose.yml

# _-------------------
# Локальный запуск
# _-------------------

run:
	go run ./cmd/trend-service

# _-------------------
# Docker-стек
# _-------------------

up:
	$(COMPOSE) up --build -d
	@echo ""
	@echo "  Service:    http://localhost:8080"
	@echo "  Prometheus: http://localhost:9090"
	@echo ""
	@echo "  Publish events:  make produce"
	@echo "  Check trends:    make trends"
	@echo "  Health:          make ready"

down:
	$(COMPOSE) down -v

logs:
	$(COMPOSE) logs -f trend-service

# _-------------------
# Тесты
# _-------------------

test:
	go test ./... -count=1 -race -timeout 60s

# _-------------------
# Бенчмарки
# _-------------------

bench:
	go test ./internal/aggregator/... -run='^$$' -bench=. -benchmem -benchtime=5s
	go test ./internal/normalize/...  -run='^$$' -bench=. -benchmem -benchtime=5s
	go test ./internal/classify/...   -run='^$$' -bench=. -benchmem -benchtime=5s

# _-------------------
# Продюсер событий
# _-------------------

produce:
	go run ./scripts/produce_events.go \
		-brokers localhost:9092 \
		-rate    1000 \
		-users   200

# _-------------------
# Нагрузочный тест
# _-------------------

load-test:
	@which hey > /dev/null 2>&1 || (echo "install: brew install hey" && exit 1)
	hey -n 200000 -c 300 -q 0 'http://localhost:8080/v1/trends?limit=10'

load-test-vegeta:
	@which vegeta > /dev/null 2>&1 || (echo "install: brew install vegeta" && exit 1)
	echo 'GET http://localhost:8080/v1/trends?limit=10' | \
		vegeta attack -rate=10000/s -duration=30s | \
		vegeta report

# _-------------------
# API-хелперы
# _-------------------

trends:
	curl -s 'http://localhost:8080/v1/trends?limit=10' | jq .

ready:
	curl -s http://localhost:8080/ready | jq .

# make stop-list-add VALUE="казино" TYPE=token REASON="маркетинговая политика"
stop-list-add:
	curl -s -X POST http://localhost:8080/v1/stop-list \
		-H 'Content-Type: application/json' \
		-d '{"value":"$(VALUE)","type":"$(TYPE)","reason":"$(REASON)"}' | jq .

stop-list-list:
	curl -s http://localhost:8080/v1/stop-list | jq .

# make stop-list-remove ID=<rule-id>
stop-list-remove:
	curl -s -X DELETE http://localhost:8080/v1/stop-list/$(ID) | jq .

# _-------------------
# Линтер
# _-------------------

lint:
	@which golangci-lint > /dev/null 2>&1 || \
		go install github.com/golangci/golangci-lint/cmd/golangci-lint@latest
	golangci-lint run ./...
