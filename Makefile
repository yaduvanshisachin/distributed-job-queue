COMPOSE = docker compose -f deploy/docker-compose.yml
N ?= 3

.PHONY: tidy build test test-e2e up down scale logs

tidy:
	go mod tidy

build:
	go build ./...

# Unit tests only (e2e tests skip themselves without the env vars below).
test:
	go test ./... -race

# Needs a local Postgres + Redis on the default ports.
test-e2e:
	TEST_DATABASE_URL='postgres://jobqueue:jobqueue@localhost:5432/jobqueue?sslmode=disable' \
	TEST_REDIS_ADDR=localhost:6379 go test ./... -race -count=1 -v

up:
	$(COMPOSE) up --build -d

scale:
	$(COMPOSE) up -d --scale worker=$(N)

logs:
	$(COMPOSE) logs -f worker api

down:
	$(COMPOSE) down
