.PHONY: infra-up infra-down build tidy run-gateway run-auth run-inventory run-aggregator load-k6 load-vegeta k8s-apply

infra-up:
	docker compose up -d redis kafka minio otel-collector

infra-down:
	docker compose down

build:
	go build -o bin/api-gateway ./cmd/api-gateway
	go build -o bin/auth-service ./cmd/auth-service
	go build -o bin/inventory-service ./cmd/inventory-service
	go build -o bin/aggregator ./cmd/aggregator
	go build -o bin/mock-app ./cmd/mock-app

tidy:
	go mod tidy

run-gateway:
	OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4318 \
	AUTH_SERVICE_URL=http://localhost:8081 \
	INVENTORY_SERVICE_URL=http://localhost:8082 \
	go run ./cmd/api-gateway

run-auth:
	OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4318 go run ./cmd/auth-service

run-inventory:
	OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4318 go run ./cmd/inventory-service

run-aggregator:
	KAFKA_BROKERS=localhost:9092 REDIS_ADDR=localhost:6379 S3_ENDPOINT=localhost:9000 go run ./cmd/aggregator

load-k6:
	k6 run scripts/load/k6-gateway.js

load-vegeta:
	bash scripts/load/vegeta.sh

k8s-apply:
	kubectl apply -f deploy/k8s/namespace.yaml
	kubectl apply -f deploy/k8s/
