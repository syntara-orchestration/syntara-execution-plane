.PHONY: install test test-coverage coverage-combine test-integration lint format typecheck openapi check-openapi-breaking check-openapi-breaking-pre-commit check-openapi-contracts check-openapi migrate image secrets certs setup compose-up compose-down generate-token kind-target submit-work sync-requirements sync-rpms-lock-yaml

TEST_ARGS ?= --ignore=tests/integration
COVERAGE_FILES ?= coverage-artifacts/*/.coverage
JUNIT_FILES ?= coverage-artifacts/*/pytest-results.xml
KIND_ARGS ?=
OPENAPI_BASE_REF ?= $(if $(GITHUB_BASE_REF),origin/$(GITHUB_BASE_REF),origin/devel)

install:
	uv sync --locked --all-groups
	uv run pre-commit install --hook-type commit-msg

test:
	uv run pytest

test-coverage:
	uv run pytest $(TEST_ARGS) --cov --cov-report=term-missing --cov-report=xml:coverage.xml --junitxml=pytest-results.xml

coverage-combine:
	uv run coverage combine --keep $(COVERAGE_FILES)
	uv run coverage xml -o coverage.xml
	uv run coverage html -d htmlcov
	uv run coverage report
	uv run python -m junitparser merge -- $(JUNIT_FILES) pytest-results.xml

test-integration:
	uv run pytest tests/integration -m integration -v

lint:
	uv run ruff check src tests

format:
	uv run ruff format --check src tests

typecheck:
	uv run mypy --strict src

openapi:
	uv run python -m tools.export_openapi

.PHONY: check-openapi-breaking
check-openapi-breaking:
	@echo "Checking OpenAPI spec for breaking changes..."
	@if ! command -v oasdiff &> /dev/null; then \
		echo "Installing oasdiff..."; \
		./scripts/openapi/install-oasdiff.sh; \
	fi
	@PR_LABELS_TEXT="$${PR_LABELS:-$${OPENAPI_PR_LABELS:-}}"; \
	if [ -n "$$PR_LABELS_TEXT" ]; then \
		uv run ./scripts/openapi/check-breaking-changes.py \
			--base $(OPENAPI_BASE_REF) \
			--head HEAD \
			--format text \
			--pr-labels "$$PR_LABELS_TEXT"; \
	else \
		uv run ./scripts/openapi/check-breaking-changes.py \
			--base $(OPENAPI_BASE_REF) \
			--head HEAD \
			--format text; \
	fi
	@echo "OpenAPI breaking changes check complete"

.PHONY: check-openapi-breaking-pre-commit
check-openapi-breaking-pre-commit:
	@BASE_REF=""; \
	if git rev-parse --verify $(OPENAPI_BASE_REF) >/dev/null 2>&1; then \
		BASE_REF="$(OPENAPI_BASE_REF)"; \
	elif git rev-parse --verify origin/$(OPENAPI_BASE_REF) >/dev/null 2>&1; then \
		BASE_REF="origin/$(OPENAPI_BASE_REF)"; \
	fi; \
	if [ -n "$$BASE_REF" ] && git diff --quiet "$$BASE_REF" -- openapi.yaml 2>/dev/null; then \
		echo "OpenAPI spec unchanged vs $$BASE_REF, skipping breaking changes check"; \
		exit 0; \
	fi; \
	if [ -z "$$BASE_REF" ]; then \
		BASE_REF="$(OPENAPI_BASE_REF)"; \
	fi; \
	$(MAKE) check-openapi-breaking OPENAPI_BASE_REF="$$BASE_REF"

.PHONY: check-openapi-contracts
check-openapi-contracts:
	@echo "Checking whether client contracts need regeneration..."
	@uv run ./scripts/openapi/check-contract-regeneration.py \
		--changed-files-from $(OPENAPI_BASE_REF)

# Fully pinned, hashed lockfiles for Cachi2/Hermeto pip prefetch.
# Konflux does not read uv.lock; keep these in sync after dependency changes.
# requirements-build.txt is the PEP 517 backends needed to build those sdists
# offline (setuptools, hatchling, cython, ...).
sync-requirements:
	uv export --frozen --python=3.12 --no-dev --no-editable --no-emit-package colorama --no-emit-package execution-plane-client --no-emit-workspace --output-file requirements.txt >/dev/null
	uv run tools/ci/filter_requirements_hashes.py
	@set -eu; \
	trap 'rm -f .requirements-build-input.txt' EXIT; \
	uv run python tools/ci/prepare_build_requirements.py; \
	uvx --from pybuild-deps==0.6.1 --python 3.12 pybuild-deps compile --generate-hashes -o requirements-build.txt .requirements-build-input.txt

# Resolve rpms.in.yaml against the runtime UBI image into rpms.lock.yaml.
# Hermeto uses the lockfile to prefetch RPMs for isolated microdnf installs.
RPM_LOCKFILE_IMAGE ?= localhost/rpm-lockfile-prototype:latest
RPM_LOCKFILE_VERSION ?= v0.30.1

sync-rpms-lock-yaml:
	@if ! podman image exists "$(RPM_LOCKFILE_IMAGE)"; then \
		echo "Building $(RPM_LOCKFILE_IMAGE) from rpm-lockfile-prototype $(RPM_LOCKFILE_VERSION)"; \
		curl -fsSL "https://raw.githubusercontent.com/konflux-ci/rpm-lockfile-prototype/$(RPM_LOCKFILE_VERSION)/Containerfile" \
			| podman build -t "$(RPM_LOCKFILE_IMAGE)" --build-arg "GIT_REF=tags/$(RPM_LOCKFILE_VERSION)" - ; \
	fi
	podman run --rm -v "$(CURDIR):/work:z" -w /work \
		"$(RPM_LOCKFILE_IMAGE)" --outfile=/work/rpms.lock.yaml rpms.in.yaml

migrate:
	uv run alembic -c alembic.ini upgrade head

image:
	podman build -f Containerfile -t localhost/execution-plane:dev .

secrets:
	./tools/generate_secrets.sh

certs:
	uv run python -m tools.generate_certs

setup: install secrets certs

compose-up: setup
	uvx podman-compose -f compose.yaml up --build

compose-down:
	uvx podman-compose -f compose.yaml down

generate-token:
	uv run python -m tools.generate_jwt_for_ep

kind-target:
	uv run python -m tools.deploy_kind_execution_target $(KIND_ARGS)

submit-work:
	uv run python -m tools.submit_work_item
