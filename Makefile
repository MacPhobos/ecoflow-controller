.DEFAULT_GOAL := help

.PHONY: help install sync lock run test test-cov lint format format-check typecheck check fix clean build proto-gen

help: ## Print available targets with descriptions
	@grep -E '^[a-zA-Z_-]+:.*## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*## "}; {printf "  %-16s %s\n", $$1, $$2}'

install: ## Install all dependencies including dev group (alias for sync)
	uv sync

sync: ## Sync dependencies from lockfile (uv sync)
	uv sync

lock: ## Refresh the lockfile (uv lock)
	uv lock

run: ## Invoke the ecoflow CLI (pass ARGS="..." to forward arguments)
	uv run ecoflow $(ARGS)

test: ## Run the test suite with pytest
	uv run pytest

test-cov: ## Run tests with coverage report
	uv run pytest --cov=ecoflow_delta --cov-report=term-missing

lint: ## Run ruff linter over src and tests
	uv run ruff check src tests

format: ## Auto-format src and tests with ruff
	uv run ruff format src tests

format-check: ## Check formatting without modifying files (CI-friendly)
	uv run ruff format --check src tests

typecheck: ## Run pyright type checker
	uv run pyright

check: lint format-check typecheck test ## Run all quality gates (lint, format-check, typecheck, test)

fix: ## Auto-fix lint errors and format src and tests
	uv run ruff check --fix src tests
	uv run ruff format src tests

clean: ## Remove build artifacts and caches
	rm -rf .pytest_cache .ruff_cache .coverage dist build
	find . -type d -name '__pycache__' -exec rm -rf {} +
	find . -type d -name '*.egg-info' -exec rm -rf {} +

build: ## Build distribution packages (uv build)
	uv build

# Regenerate the protobuf bindings used by the MQTT decode pipeline.
# Sources live in src/ecoflow_delta/proto/*.proto; outputs are *_pb2.py files
# in the same directory. The generated files are committed so the package
# works without a protoc toolchain present at install time.
PROTO_DIR := src/ecoflow_delta/proto
PROTO_SRCS := $(PROTO_DIR)/envelope.proto $(PROTO_DIR)/delta3plus.proto

proto-gen: ## Regenerate *_pb2.py from the .proto schemas
	uv run python -m grpc_tools.protoc -I $(PROTO_DIR) --python_out=$(PROTO_DIR) $(PROTO_SRCS)
