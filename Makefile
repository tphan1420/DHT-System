.PHONY: help init up down logs status smoke node-shell clean

ifeq ($(OS),Windows_NT)
SMOKE_COMMAND = powershell -NoProfile -ExecutionPolicy Bypass -File scripts/smoke-test.ps1
else
SMOKE_COMMAND = bash scripts/smoke-test.sh
endif

help: ## Show available commands
	@awk 'BEGIN {FS = ":.*?## "} /^[a-zA-Z_-]+:.*?## / {printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2}' $(MAKEFILE_LIST)

init: ## Create .env from .env.example
	@bash scripts/init.sh

up: ## Build and start the KadShare peer nodes in the background
	docker compose up --build -d
	@bash -c 'set -a; [ ! -f .env ] || . ./.env; echo "Open http://localhost:$${KADSHARE_HTTP_HOST_PORT:-8080} in a browser"'

down: ## Stop and remove containers
	docker compose down

logs: ## Follow logs of running containers
	docker compose logs -f

status: ## Show the status of all peer containers
	docker compose ps

smoke: ## Check the bootstrap node HTTP port
	@$(SMOKE_COMMAND)

node-shell: ## Open a shell inside the bootstrap peer container
	docker compose exec bootstrap sh

clean: ## Remove containers, volumes and built images
	docker compose down -v --rmi local --remove-orphans
