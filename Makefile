.PHONY: up down ps test

COMPOSE := docker compose

up:
	@$(COMPOSE) up -d

down:
	@$(COMPOSE) down

ps:
	@$(COMPOSE) ps

test:
	go test -v -race ./...

