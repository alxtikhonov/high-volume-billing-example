# High-Volume Billing Example

This repository contains example code for handling **10,000+ transactions per second** in a billing system.

## Architecture

- **Go** for API and workers
- **Redis** for hot path (atomic Lua scripts)
- **PostgreSQL** for cold storage (partitioned tables)
- **Redis Streams** for reliable async processing

## Quick Start

```bash
# Start Redis and PostgreSQL
docker-compose up -d

# Run migrations
make migrate

# Start API server (terminal 1)
make run-api

# Start worker (terminal 2)
make run-worker

# Run load simulator (terminal 3)
make run-simulator