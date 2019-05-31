# DataFlow - Enterprise Data Pipeline Platform
# Makefile for development, testing, and deployment automation

# Variables
PYTHON := python3
PIP := pip3
DOCKER := docker
DOCKER_COMPOSE := docker-compose
PROJECT_NAME := dataflow-platform
VERSION := $(shell python setup.py --version)

# Colors for output
RED := \033[0;31m
GREEN := \033[0;32m
YELLOW := \033[0;33m
BLUE := \033[0;34m
RESET := \033[0m

.PHONY: help install dev-install test lint format clean build docker run-dev deploy docs

# Default target
help:
	@echo "$(BLUE)DataFlow - Enterprise Data Pipeline Platform$(RESET)"
	@echo "$(BLUE)Version: $(VERSION)$(RESET)"
	@echo ""
	@echo "Available targets:"
	@echo "$(GREEN)  install$(RESET)      - Install production dependencies"
	@echo "$(GREEN)  dev-install$(RESET)  - Install development dependencies"
	@echo "$(GREEN)  test$(RESET)         - Run test suite"
	@echo "$(GREEN)  test-cov$(RESET)     - Run tests with coverage report"
	@echo "$(GREEN)  lint$(RESET)         - Run code linting"
	@echo "$(GREEN)  format$(RESET)       - Format code with black"
	@echo "$(GREEN)  type-check$(RESET)   - Run type checking with mypy"
	@echo "$(GREEN)  clean$(RESET)        - Clean build artifacts"
	@echo "$(GREEN)  build$(RESET)        - Build distribution packages"
	@echo "$(GREEN)  docker$(RESET)       - Build Docker image"
	@echo "$(GREEN)  run-dev$(RESET)      - Start development environment"
	@echo "$(GREEN)  deploy$(RESET)       - Deploy to production"
	@echo "$(GREEN)  docs$(RESET)         - Build documentation"
	@echo "$(GREEN)  benchmark$(RESET)    - Run performance benchmarks"

# Installation targets
install:
	@echo "$(BLUE)Installing production dependencies...$(RESET)"
	$(PIP) install -r requirements.txt
	$(PIP) install -e .
	@echo "$(GREEN)✓ Installation complete$(RESET)"

dev-install:
	@echo "$(BLUE)Installing development dependencies...$(RESET)"
	$(PIP) install -r requirements.txt
	$(PIP) install -e .[dev,all]
	pre-commit install
	@echo "$(GREEN)✓ Development environment ready$(RESET)"

# Testing targets
test:
	@echo "$(BLUE)Running test suite...$(RESET)"
	pytest tests/ -v --tb=short
	@echo "$(GREEN)✓ All tests passed$(RESET)"

test-cov:
	@echo "$(BLUE)Running tests with coverage...$(RESET)"
	pytest tests/ -v --cov=dataflow --cov-report=html --cov-report=term-missing
	@echo "$(GREEN)✓ Coverage report generated in htmlcov/$(RESET)"

test-integration:
	@echo "$(BLUE)Running integration tests...$(RESET)"
	pytest tests/integration/ -v --tb=short -m "integration"
	@echo "$(GREEN)✓ Integration tests passed$(RESET)"

test-e2e:
	@echo "$(BLUE)Running end-to-end tests...$(RESET)"
	$(DOCKER_COMPOSE) up -d
	sleep 30  # Wait for services to start
	pytest tests/e2e/ -v --tb=short -m "e2e"
	$(DOCKER_COMPOSE) down
	@echo "$(GREEN)✓ E2E tests passed$(RESET)"

# Code quality targets
lint:
	@echo "$(BLUE)Running code linting...$(RESET)"
	flake8 dataflow/ tests/
	pylint dataflow/
	@echo "$(GREEN)✓ Code linting passed$(RESET)"

format:
	@echo "$(BLUE)Formatting code with black...$(RESET)"
	black dataflow/ tests/ --line-length 100
	isort dataflow/ tests/
	@echo "$(GREEN)✓ Code formatted$(RESET)"

type-check:
	@echo "$(BLUE)Running type checking...$(RESET)"
	mypy dataflow/ --ignore-missing-imports
	@echo "$(GREEN)✓ Type checking passed$(RESET)"

security:
	@echo "$(BLUE)Running security checks...$(RESET)"
	bandit -r dataflow/ -f json -o security-report.json
	safety check
	@echo "$(GREEN)✓ Security checks passed$(RESET)"

# Build targets
clean:
	@echo "$(BLUE)Cleaning build artifacts...$(RESET)"
	rm -rf build/ dist/ *.egg-info/
	rm -rf .pytest_cache/ .coverage htmlcov/
	rm -rf .mypy_cache/ .tox/
	find . -type d -name __pycache__ -exec rm -rf {} +
	find . -type f -name "*.pyc" -delete
	@echo "$(GREEN)✓ Clean complete$(RESET)"

build: clean
	@echo "$(BLUE)Building distribution packages...$(RESET)"
	$(PYTHON) setup.py sdist bdist_wheel
	@echo "$(GREEN)✓ Built packages in dist/$(RESET)"

# Docker targets
docker:
	@echo "$(BLUE)Building Docker image...$(RESET)"
	$(DOCKER) build -t $(PROJECT_NAME):$(VERSION) .
	$(DOCKER) build -t $(PROJECT_NAME):latest .
	@echo "$(GREEN)✓ Docker image built: $(PROJECT_NAME):$(VERSION)$(RESET)"

docker-push:
	@echo "$(BLUE)Pushing Docker image to registry...$(RESET)"
	$(DOCKER) push $(PROJECT_NAME):$(VERSION)
	$(DOCKER) push $(PROJECT_NAME):latest
	@echo "$(GREEN)✓ Docker image pushed$(RESET)"

# Development targets
run-dev:
	@echo "$(BLUE)Starting development environment...$(RESET)"
	$(DOCKER_COMPOSE) up -d postgres redis kafka
	sleep 10  # Wait for services to start
	$(PYTHON) -m dataflow.cli server --host 0.0.0.0 --port 8000
	@echo "$(GREEN)✓ Development server started$(RESET)"

run-dev-full:
	@echo "$(BLUE)Starting full development stack...$(RESET)"
	$(DOCKER_COMPOSE) up -d
	@echo "$(GREEN)✓ Full development stack started$(RESET)"
	@echo "$(BLUE)Services available at:$(RESET)"
	@echo "  DataFlow API: http://localhost:8000"
	@echo "  DataFlow UI:  http://localhost:8080"
	@echo "  Grafana:      http://localhost:3000 (admin/dataflow_admin)"
	@echo "  Kibana:       http://localhost:5601"
	@echo "  MinIO:        http://localhost:9000 (dataflow_access_key/dataflow_secret_key)"

stop-dev:
	@echo "$(BLUE)Stopping development environment...$(RESET)"
	$(DOCKER_COMPOSE) down
	@echo "$(GREEN)✓ Development environment stopped$(RESET)"

# Database targets
db-migrate:
	@echo "$(BLUE)Running database migrations...$(RESET)"
	alembic upgrade head
	@echo "$(GREEN)✓ Database migrations complete$(RESET)"

db-reset:
	@echo "$(YELLOW)Resetting database (WARNING: This will delete all data!)$(RESET)"
	@read -p "Are you sure? [y/N] " -n 1 -r; \
	echo; \
	if [[ $$REPLY =~ ^[Yy]$$ ]]; then \
		$(DOCKER_COMPOSE) down -v; \
		$(DOCKER_COMPOSE) up -d postgres; \
		sleep 5; \
		alembic upgrade head; \
		echo "$(GREEN)✓ Database reset complete$(RESET)"; \
	else \
		echo "$(BLUE)Database reset cancelled$(RESET)"; \
	fi

# Deployment targets
deploy-staging:
	@echo "$(BLUE)Deploying to staging environment...$(RESET)"
	kubectl apply -f kubernetes/staging/
	kubectl rollout status deployment/dataflow-engine -n dataflow-staging
	@echo "$(GREEN)✓ Deployed to staging$(RESET)"

deploy-production:
	@echo "$(BLUE)Deploying to production environment...$(RESET)"
	@echo "$(YELLOW)⚠  Production deployment requires approval$(RESET)"
	@read -p "Deploy version $(VERSION) to production? [y/N] " -n 1 -r; \
	echo; \
	if [[ $$REPLY =~ ^[Yy]$$ ]]; then \
		kubectl apply -f kubernetes/production/; \
		kubectl rollout status deployment/dataflow-engine -n dataflow-production; \
		echo "$(GREEN)✓ Deployed to production$(RESET)"; \
	else \
		echo "$(BLUE)Production deployment cancelled$(RESET)"; \
	fi

# Documentation targets
docs:
	@echo "$(BLUE)Building documentation...$(RESET)"
	cd docs && make html
	@echo "$(GREEN)✓ Documentation built in docs/_build/html/$(RESET)"

docs-serve:
	@echo "$(BLUE)Serving documentation locally...$(RESET)"
	cd docs/_build/html && $(PYTHON) -m http.server 8080
	@echo "$(GREEN)✓ Documentation available at http://localhost:8080$(RESET)"

# Monitoring targets
metrics:
	@echo "$(BLUE)Collecting system metrics...$(RESET)"
	curl -s http://localhost:9090/metrics | grep dataflow
	@echo "$(GREEN)✓ Metrics collected$(RESET)"

health-check:
	@echo "$(BLUE)Checking system health...$(RESET)"
	curl -f http://localhost:8000/health || (echo "$(RED)✗ Health check failed$(RESET)" && exit 1)
	@echo "$(GREEN)✓ System is healthy$(RESET)"

# Performance targets
benchmark:
	@echo "$(BLUE)Running performance benchmarks...$(RESET)"
	$(PYTHON) -m pytest tests/benchmark/ -v --benchmark-only
	@echo "$(GREEN)✓ Benchmarks complete$(RESET)"

load-test:
	@echo "$(BLUE)Running load tests...$(RESET)"
	locust -f tests/load/locustfile.py --host=http://localhost:8000
	@echo "$(GREEN)✓ Load test complete$(RESET)"

# Utility targets
logs:
	@echo "$(BLUE)Following application logs...$(RESET)"
	$(DOCKER_COMPOSE) logs -f dataflow-engine

shell:
	@echo "$(BLUE)Opening interactive shell...$(RESET)"
	$(DOCKER_COMPOSE) exec dataflow-engine bash

psql:
	@echo "$(BLUE)Connecting to PostgreSQL...$(RESET)"
	$(DOCKER_COMPOSE) exec postgres psql -U dataflow -d dataflow

redis-cli:
	@echo "$(BLUE)Connecting to Redis...$(RESET)"
	$(DOCKER_COMPOSE) exec redis redis-cli

# Release targets
release: test lint type-check build
	@echo "$(BLUE)Creating release $(VERSION)...$(RESET)"
	git tag v$(VERSION)
	git push origin v$(VERSION)
	twine upload dist/*
	@echo "$(GREEN)✓ Release $(VERSION) published$(RESET)"

# CI/CD helpers
ci-setup:
	@echo "$(BLUE)Setting up CI environment...$(RESET)"
	$(PIP) install -r requirements.txt
	$(PIP) install -e .[dev,all]
	@echo "$(GREEN)✓ CI environment ready$(RESET)"

ci-test: lint type-check test test-integration
	@echo "$(GREEN)✓ All CI checks passed$(RESET)"

# Show current status
status:
	@echo "$(BLUE)DataFlow Status$(RESET)"
	@echo "Version: $(VERSION)"
	@echo "Python: $$($(PYTHON) --version)"
	@echo "Docker: $$($(DOCKER) --version)"
	@if $(DOCKER_COMPOSE) ps | grep -q "Up"; then \
		echo "$(GREEN)Development stack: Running$(RESET)"; \
		$(DOCKER_COMPOSE) ps; \
	else \
		echo "$(YELLOW)Development stack: Stopped$(RESET)"; \
	fi