.PHONY: run-api run-worker run-simulator migrate clean

run-api:
    go run cmd/api/main.go

run-worker:
    go run cmd/worker/main.go

run-simulator:
    go run cmd/simulator/main.go

migrate:
    docker-compose exec -T postgres psql -U user -d billing < internal/postgres/schema.sql

clean:
    docker-compose down -v
    rm -rf ./tmp

deps:
    go mod download
    go mod tidy

test:
    go test -v ./...