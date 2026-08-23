# Common operations. `make help` lists everything.
#
# Python 3.12 is the supported runtime — see the note at the top of
# requirements.txt for why the version matters.

PYTHON      ?= python3.12
VENV        ?= .venv
BIN         := $(VENV)/bin
PYTEST_ARGS ?=

.DEFAULT_GOAL := help
.PHONY: help venv install install-dev test test-cov lint fmt check run \
        check-proxies check-identity docker-prep docker-build docker-up docker-down \
        clean clean-logs secrets-check preflight

help: ## Show this help
	@grep -hE '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) \
		| awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-16s\033[0m %s\n", $$1, $$2}'

venv: ## Create the virtualenv
	$(PYTHON) -m venv $(VENV)
	$(BIN)/pip install --upgrade pip

install: venv ## Install runtime dependencies
	$(BIN)/pip install -r requirements.txt

install-dev: venv ## Install runtime + dev/test dependencies
	$(BIN)/pip install -r requirements-dev.txt

test: ## Run the test suite
	$(BIN)/python -m pytest $(PYTEST_ARGS)

test-cov: ## Run tests with a coverage report
	$(BIN)/python -m pytest --cov=. --cov-report=term-missing --cov-report=html $(PYTEST_ARGS)

check-proxies: ## Grade the proxy pool against the live gateway
	$(BIN)/python check_proxies.py $(PROXY_ARGS)

check-identity: ## Find a browser identity the gateway currently accepts
	$(BIN)/python check_identity.py $(IDENTITY_ARGS)

lint: ## Lint without modifying anything
	$(BIN)/ruff check .

fmt: ## Apply safe lint fixes
	$(BIN)/ruff check --fix .

secrets-check: ## Fail if anything secret-bearing is tracked by git
	@# Same pattern CI uses. `^\.env$$` alone missed .env.local and .env.production.
	@if git ls-files \
		| grep -E '^\.env$$|^\.env\.|^proxies\.txt$$|\.pem$$|\.key$$|\.crt$$|\.p12$$|\.db$$' \
		| grep -vE '^\.env\.example$$' ; then \
		echo "ERROR: secret-bearing files are tracked in git (above)"; exit 1; \
	else echo "OK: no secret-bearing files tracked"; fi

check: lint test secrets-check ## The fast local gate (CI adds gitleaks + an image scan)

preflight: ## Verify a deployment host is actually ready
	@echo "python:      $$($(BIN)/python -V 2>&1)"
	@test -f .env && echo ".env:        present" || echo ".env:        MISSING (copy .env.example)"
	@test -f proxies.txt && echo "proxies.txt: $$(grep -cvE '^\s*(#|$$)' proxies.txt) entries" \
		|| echo "proxies.txt: MISSING (scanning will run direct-only)"
	@test -f watchlist.db && echo "database:    present" || echo "database:    will be created on first run"
	@$(BIN)/python -c "import curl_cffi; from curl_cffi.requests.impersonate import DEFAULT_CHROME as d; print('curl_cffi:   %s (impersonates %s)' % (curl_cffi.__version__, d))" \
		|| echo "curl_cffi:   MISSING -- required; the gateway checks the TLS fingerprint"
	@$(BIN)/python -c "import browser_identity as b; t=b.impersonate_target(); ok=str(b.chrome_major_int()) in t; print('identity:    declaring Chrome %s, impersonating %s%s' % (b.CHROME_MAJOR, t, '' if ok else '   <-- MISMATCH: every request will 206'))" 2>/dev/null \
		|| echo "identity:    could not check (set TOKEN/PORT/BASE_URL)"
	@command -v curl >/dev/null && echo "curl:        $$(curl --version | head -1) (optional; --debug and HD_HTTP_TRANSPORT=curl only)" \
		|| echo "curl:        absent (fine -- curl_cffi is the transport)"

run: ## Run the bot in the foreground
	$(BIN)/python main.py

docker-build: ## Build the container image
	docker build -t hd-clearance-bot:latest .

docker-prep: ## Create the host paths the compose bind-mounts expect
	@# Docker creates a missing bind-mount source as a root-owned DIRECTORY, so on
	@# a fresh clone `docker compose up` silently turns watchlist.db and
	@# proxies.txt into directories the app cannot open and you cannot delete
	@# without sudo. Creating them first is the whole fix.
	@touch watchlist.db proxies.txt
	@mkdir -p certs logs output_files uploads
	@echo "host paths ready for the compose bind-mounts"

docker-up: docker-prep ## Start via docker compose
	docker compose up -d --build

docker-down: ## Stop the compose stack
	docker compose down

clean: ## Remove caches and build artefacts
	find . -type d -name __pycache__ -prune -exec rm -rf {} + 2>/dev/null || true
	rm -rf .pytest_cache .ruff_cache .coverage htmlcov

clean-logs: ## Truncate the main log and clear the archive
	@: > bot.log 2>/dev/null || true
	@find logs -type f ! -name .gitkeep -delete 2>/dev/null || true
	@echo "logs cleared"
