.PHONY: build run-api run-worker run-simulator migrate clean deps test

build:
	go build ./...

run-api:
	go run ./cmd/api

run-worker:
	go run ./cmd/worker

run-simulator:
	go run ./cmd/simulator

migrate:
	docker compose exec -T postgres psql -U user -d billing < internal/postgres/schema.sql

clean:
	docker compose down -v
	rm -rf ./tmp

deps:
	go mod download
	go mod tidy

test:
	go test -v ./...
