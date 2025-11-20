# Mercari US Data Pipeline - Build and Deployment Automation
# 
# This Makefile provides common commands for development, testing, and deployment
# of the Mercari data pipeline. It includes both simple and complex tasks to 
# accommodate different use cases and development workflows.
#
# Last Updated: November 2025
# Author: Data Engineering Team

.PHONY: help install test lint format clean deploy docs

# Default target - show help when no target specified
.DEFAULT_GOAL := help

# Variables - customize these for your environment
PYTHON := python3
PIP := pip3
VENV := venv
PYTEST := pytest
BLACK := black
FLAKE8 := flake8
MYPY := mypy
SHELL := /bin/bash

# Colors for output (if terminal supports it)
ifeq ($(shell test -t 0 && echo true),true)
	RED    := \033[31m
	GREEN  := \033[32m
	YELLOW := \033[33m
	BLUE   := \033[34m
	CYAN   := \033[36m
	NC     := \033[0m
else
	RED    := 
	GREEN  := 
	YELLOW := 
	BLUE   := 
	CYAN   := 
	NC     := 
endif


help: 
	@echo "$(CYAN)Mercari US Data Pipeline - Available Commands$(NC)"
	@echo ""
	@echo "$(BLUE)Quick Start:$(NC)"
	@echo "  $(GREEN)make install$(NC)    - Install all dependencies"
	@echo "  $(GREEN)make test$(NC)       - Run all tests"
	@echo "  $(GREEN)make run-full$(NC)   - Run complete pipeline"
	@echo ""
	@echo "$(BLUE)Development:$(NC)"
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | \
		awk 'BEGIN {FS = ":.*?## "}; {printf "  $(GREEN)%-20s$(NC) %s\n", $$1, $$2}' | \
		sort


install:
	@echo "$(BLUE)Installing dependencies...$(NC)"
	@if [ ! -d "$(VENV)" ]; then \
		echo "Creating virtual environment..."; \
		$(PYTHON) -m venv $(VENV); \
	fi
	@echo "Activating virtual environment..."
	@. $(VENV)/bin/activate && \
	$(PIP) install --upgrade pip && \
	$(PIP) install -r requirements.txt
	@echo "$(GREEN)Dependencies installed successfully!$(NC)"
	@echo "Run 'source $(VENV)/bin/activate' to use the environment"

install-dev: 
	@echo "$(BLUE)Installing development dependencies...$(NC)"
	@. $(VENV)/bin/activate && \
	$(PIP) install --upgrade pip && \
	$(PIP) install -r requirements.txt && \
	$(PIP) install pytest pytest-cov black flake8 mypy isort jupyter ipython
	@echo "$(GREEN)Development dependencies installed!$(NC)"


test:
	@echo "$(BLUE)Running test suite...$(NC)"
	@. $(VENV)/bin/activate && \
	$(PYTEST) tests/ -v --cov=src --cov-report=html --cov-report=term-missing
	@echo "$(GREEN)Test suite completed!$(NC)"
	@echo "Coverage report available in htmlcov/"

test-fast:
	@echo "$(BLUE)Running fast tests...$(NC)"
	@. $(VENV)/bin/activate && \
	$(PYTEST) tests/ -v --tb=short
	@echo "$(GREEN)Fast tests completed!$(NC)"

test-unit:
	@echo "$(BLUE)Running unit tests...$(NC)"
	@. $(VENV)/bin/activate && \
	$(PYTEST) tests/test_pipeline.py -v
	@echo "$(GREEN)Unit tests completed!$(NC)"

test-integration: 
	@echo "$(BLUE)Running integration tests...$(NC)"
	@. $(VENV)/bin/activate && \
	$(PYTEST) tests/ -k "integration" -v
	@echo "$(GREEN)Integration tests completed!$(NC)"


lint: 
	@echo "$(BLUE)Running code linting...$(NC)"
	@. $(VENV)/bin/activate && \
	$(FLAKE8) src/ tests/ --max-line-length=120 \
		--exclude=__pycache__,.git,.tox,build,dist,*.egg-info,.venv
	@echo "$(GREEN)Linting completed!$(NC)"

format:
	@echo "$(BLUE)Formatting code...$(NC)"
	@. $(VENV)/bin/activate && \
	$(BLACK) src/ tests/ --line-length=120 --exclude="__pycache__"
	@echo "$(GREEN)Code formatting completed!$(NC)"

format-check: 
	@echo "$(BLUE)Checking code format...$(NC)"
	@. $(VENV)/bin/activate && \
	$(BLACK) src/ tests/ --line-length=120 --check --exclude="__pycache__"
	@echo "$(GREEN)Format check completed!$(NC)"

type-check:
	@echo "$(BLUE)Running type checks...$(NC)"
	@. $(VENV)/bin/activate && \
	$(MYPY) src/ --ignore-missing-imports --show-error-codes
	@echo "$(GREEN)Type checking completed!$(NC)"

import-sort: 
	@echo "$(BLUE)Sorting imports...$(NC)"
	@. $(VENV)/bin/activate && \
	isort src/ tests/ --profile black
	@echo "$(GREEN)Import sorting completed!$(NC)"


quality: lint format-check type-check 
	@echo "$(GREEN)All quality checks passed!$(NC)"

quality-fix: format import-sort 


clean: 
	@echo "$(BLUE)Cleaning up generated files...$(NC)"
	@find . -type d -name "__pycache__" -exec rm -rf {} + 2>/dev/null || true
	@find . -type f -name "*.pyc" -delete 2>/dev/null || true
	@find . -type f -name "*.pyo" -delete 2>/dev/null || true
	@find . -type f -name "*.log" -delete 2>/dev/null || true
	@find . -type f -name ".coverage" -delete 2>/dev/null || true
	@find . -type d -name "*.egg-info" -exec rm -rf {} + 2>/dev/null || true
	@find . -type d -name ".pytest_cache" -exec rm -rf {} + 2>/dev/null || true
	@find . -type d -name ".mypy_cache" -exec rm -rf {} + 2>/dev/null || true
	@find . -type d -name "htmlcov" -exec rm -rf {} + 2>/dev/null || true
	@find . -type d -name ".coverage" -exec rm -rf {} + 2>/dev/null || true
	@rm -rf build/ dist/ *.egg-info/ 2>/dev/null || true
	@echo "$(GREEN)Cleanup completed!$(NC)"

clean-all: clean
	@echo "$(BLUE)Cleaning everything including virtual environment...$(NC)"
	@rm -rf $(VENV)/ 2>/dev/null || true
	@echo "$(GREEN)Deep cleanup completed!$(NC)"


validate-config:
	@echo "$(BLUE)Validating configuration...$(NC)"
	@. $(VENV)/bin/activate && \
	$(PYTHON) -c "import yaml; yaml.safe_load(open('config/pipeline_config.yaml'))" && \
	echo "Configuration file is valid!"
	@echo "$(GREEN)Configuration validation passed!$(NC)"

validate-all: validate-config 


docs: 
	@echo "$(BLUE)Generating documentation...$(NC)"
	@if [ -d "docs/" ]; then \
		echo "Documentation already exists in docs/ directory"; \
	else \
		echo "Creating docs/ directory with template files"; \
		mkdir -p docs && \
		echo "# Project Documentation" > docs/README.md; \
	fi
	@echo "$(GREEN)Documentation setup completed!$(NC)"

docs-serve:
	@echo "$(BLUE)Serving documentation at http://localhost:8000$(NC)"
	@mkdocs serve --dev-addr=localhost:8000


run-bronze:
	@echo "$(BLUE)Running Bronze layer...$(NC)"
	@. $(VENV)/bin/activate && \
	$(PYTHON) src/main_pipeline.py --layer bronze --config config/pipeline_config.yaml
	@echo "$(GREEN)Bronze layer execution completed!$(NC)"

run-silver: 
	@echo "$(BLUE)Running Silver layer...$(NC)"
	@. $(VENV)/bin/activate && \
	$(PYTHON) src/main_pipeline.py --layer silver --config config/pipeline_config.yaml
	@echo "$(GREEN)Silver layer execution completed!$(NC)"

run-gold: 
	@echo "$(BLUE)Running Gold layer...$(NC)"
	@. $(VENV)/bin/activate && \
	$(PYTHON) src/main_pipeline.py --layer gold --config config/pipeline_config.yaml
	@echo "$(GREEN)Gold layer execution completed!$(NC)"

run-full: 
	@echo "$(BLUE)Running complete pipeline...$(NC)"
	@. $(VENV)/bin/activate && \
	$(PYTHON) src/main_pipeline.py --layer full --config config/pipeline_config.yaml
	@echo "$(GREEN)Full pipeline execution completed!$(NC)"

run-test:
	@echo "$(BLUE)Running pipeline with test data...$(NC)"
	@. $(VENV)/bin/activate && \
	$(PYTHON) src/main_pipeline.py --layer full --config config/pipeline_config.yaml --verbose
	@echo "$(GREEN)Test run completed!$(NC)"


deploy-dev: 
	@echo "$(BLUE)Deploying to development environment...$(NC)"
	@echo "Note: This requires Databricks CLI and Azure DevOps pipeline setup"
	@echo "See docs/deployment_guide.md for detailed instructions"
	@echo "$(YELLOW)Deployment to dev environment would be triggered here$(NC)"

deploy-staging:  
	@echo "$(BLUE)Deploying to staging environment...$(NC)"
	@echo "Note: This requires Databricks CLI and Azure DevOps pipeline setup"
	@echo "See docs/deployment_guide.md for detailed instructions"
	@echo "$(YELLOW)Deployment to staging environment would be triggered here$(NC)"

deploy-prod: 
	@echo "$(RED)Deploying to production environment...$(NC)"
	@echo "WARNING: This will deploy to production!"
	@echo "Make sure all tests pass and code is reviewed"
	@echo "Note: This requires Databricks CLI and Azure DevOps pipeline setup"
	@echo "See docs/deployment_guide.md for detailed instructions"
	@echo "$(YELLOW)Production deployment would be triggered here$(NC)"


setup-databricks: 
	@echo "$(BLUE)Setting up Databricks workspace...$(NC)"
	@echo "Please follow these manual steps:"
	@echo "1. Create Databricks secrets scope for pipeline credentials"
	@echo "2. Upload configuration files to Databricks workspace"
	@echo "3. Create and configure Databricks job using deployment/databricks_job_config.json"
	@echo ""
	@echo "See docs/setup_guide.md for detailed step-by-step instructions"

setup-aws: 
	@echo "$(BLUE)Setting up AWS infrastructure...$(NC)"
	@echo "Navigate to deployment/terraform/ directory and run:"
	@echo "  terraform init"
	@echo "  terraform plan"
	@echo "  terraform apply"
	@echo ""
	@echo "See docs/setup_guide.md for detailed instructions"

setup-sql-server: 
	@echo "$(BLUE)Setting up SQL Server data warehouse...$(NC)"
	@echo "Execute the following SQL script:"
	@echo "  sql/create_tables.sql"
	@echo ""
	@echo "See docs/setup_guide.md for detailed instructions"

setup-all: setup-databricks setup-aws setup-sql-server 


monitor: 
	@echo "$(BLUE)Pipeline monitoring dashboard would be displayed here$(NC)"
	@echo "This requires integration with monitoring tools (Datadog, etc.)"

logs:
	@echo "$(BLUE)Recent pipeline execution logs:$(NC)"
	@find . -name "*.log" -type f -exec tail -n 20 {} \; 2>/dev/null || \
		echo "No log files found. Make sure pipeline has been run with logging enabled."

backup: 
	@echo "$(BLUE)Creating backup...$(NC)"
	@BACKUP_FILE="backup_$(shell date +%Y%m%d_%H%M%S).tar.gz" && \
	tar -czf $$BACKUP_FILE \
		src/ config/ sql/ deployment/ docs/ tests/ \
		README.md requirements.txt Makefile .gitignore && \
	echo "Backup created: $$BACKUP_FILE"
	@echo "$(GREEN)Backup completed!$(NC)"

restore-backup: 
	@echo "$(RED)Restore backup functionality - use with caution!$(NC)"
	@echo "Usage: make restore-backup BACKUP_FILE=backup_YYYYMMDD_HHMMSS.tar.gz"


check-dependencies:
	@echo "$(BLUE)Checking for outdated dependencies...$(NC)"
	@. $(VENV)/bin/activate && \
	$(PIP) list --outdated
	@echo "$(GREEN)Dependency check completed!$(NC)"

update-dependencies:
	@echo "$(YELLOW)Updating dependencies...$(NC)"
	@. $(VENV)/bin/activate && \
	$(PIP) install --upgrade -r requirements.txt
	@echo "$(GREEN)Dependencies updated!$(NC)"

security-scan: 
	@echo "$(BLUE)Running security scan...$(NC)"
	@. $(VENV)/bin/activate && \
	$(PIP) install safety 2>/dev/null || true && \
	safety check
	@echo "$(GREEN)Security scan completed!$(NC)"


dev-setup: install-dev 
	@echo "$(BLUE)Setting up complete development environment...$(NC)"
	@make install-dev
	@echo "$(GREEN)Development environment ready!$(NC)"
	@echo "Run 'source $(VENV)/bin/activate' to start development"

debug: 
	@echo "$(BLUE)Running pipeline with debug logging...$(NC)"
	@. $(VENV)/bin/activate && \
	$(PYTHON) src/main_pipeline.py --layer full --verbose --config config/pipeline_config.yaml

profile: 
	@echo "$(BLUE)Running pipeline with performance profiling...$(NC)"
	@. $(VENV)/bin/activate && \
	$(PYTHON) -m cProfile -o pipeline_profile.prof src/main_pipeline.py --layer full && \
	echo "Profile results saved to pipeline_profile.prof"
	@echo "View with: $(PYTHON) -m pstats pipeline_profile.prof"


notebook: 
	@echo "$(BLUE)Starting Jupyter notebook...$(NC)"
	@. $(VENV)/bin/activate && \
	jupyter notebook --ip=0.0.0.0 --port=8888 --no-browser --allow-root


quick-test: clean install test-fast quality 
	@echo "$(GREEN)Quick test workflow completed!$(NC)"

full-test: clean install test quality 
	@echo "$(GREEN)Full test workflow completed!$(NC)"

ci: quality test 
	@echo "$(BLUE)Running CI pipeline checks...$(NC)"
	@make quality
	@make test
	@echo "$(GREEN)CI pipeline checks completed!$(NC)"


info: 
	@echo "$(CYAN)Mercari US Data Pipeline Information:$(NC)"
	@echo "Python version: $(shell $(PYTHON) --version)"
	@echo "Virtual environment: $(VENV)"
	@echo "Project structure:"
	@find . -type f -name "*.py" | head -10 | sed 's/^/  /'
	@echo "... and more files"
	@echo ""
	@echo "Quick commands:"
	@echo "  make help         - Show all available commands"
	@echo "  make quick-test   - Run quick test workflow"
	@echo "  make run-full     - Run complete pipeline"


all: clean install quality test 
	@echo "$(GREEN)Complete workflow finished!$(NC)"


.PHONY: help install install-dev test test-fast test-unit test-integration \
        lint format format-check type-check import-sort quality quality-fix \
        clean clean-all validate-config validate-all docs docs-serve \
        run-bronze run-silver run-gold run-full run-test \
        deploy-dev deploy-staging deploy-prod setup-databricks setup-aws \
        setup-sql-server setup-all monitor logs backup restore-backup \
        check-dependencies update-dependencies security-scan dev-setup \
        debug profile notebook quick-test full-test ci info all


