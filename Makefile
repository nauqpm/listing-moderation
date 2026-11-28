.PHONY: run test lint

PORT ?= 8080

run:
	@set -eu; \
	PROJECT="lm-run-$$(date +%s)-$$$$"; \
	CLEANED=0; \
	COMPOSE_PID=""; \
	cleanup() { \
		if [ "$$CLEANED" -eq 0 ]; then \
			CLEANED=1; \
			docker compose -p "$$PROJECT" down -v --remove-orphans >/dev/null 2>&1 || true; \
		fi; \
	}; \
	stop_and_cleanup() { \
		if [ -n "$$COMPOSE_PID" ]; then \
			kill -TERM "$$COMPOSE_PID" 2>/dev/null || true; \
			wait "$$COMPOSE_PID" 2>/dev/null || true; \
		fi; \
		cleanup; \
	}; \
	trap 'stop_and_cleanup; exit 130' INT; \
	trap 'stop_and_cleanup; exit 143' TERM; \
	trap cleanup EXIT; \
	docker compose -p "$$PROJECT" build bootstrap; \
	PORT="$(PORT)" docker compose -p "$$PROJECT" up & \
	COMPOSE_PID=$$!; \
	wait "$$COMPOSE_PID"

test:
	@set -eu; \
	PROJECT="lm-test-$$(date +%s)-$$$$"; \
	CLEANED=0; \
	cleanup() { \
		if [ "$$CLEANED" -eq 0 ]; then \
			CLEANED=1; \
			docker compose -f docker-compose.test.yml -p "$$PROJECT" down -v --remove-orphans >/dev/null 2>&1 || true; \
		fi; \
	}; \
	trap 'cleanup; exit 130' INT; \
	trap 'cleanup; exit 143' TERM; \
	trap cleanup EXIT; \
	docker compose -f docker-compose.test.yml -p "$$PROJECT" build test; \
	EXIT_CODE=0; \
	docker compose -f docker-compose.test.yml -p "$$PROJECT" run --rm test || EXIT_CODE=$$?; \
	exit "$$EXIT_CODE"

lint:
	@set -eu; \
	docker build --target test -t listing-moderation-test:local .; \
	docker run --rm listing-moderation-test:local ruff check src tests alembic
