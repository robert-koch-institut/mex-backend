.PHONY: all ensure-uv hooks install lint unit test wheel image run start docs
all: install lint test

SHELL := /bin/bash
.SHELLFLAGS := -ec

LATEST = $(shell git describe --tags $(shell git rev-list --tags --max-count=1))
PWD = $(shell pwd)

UV_VERSION := 0.13.15
UV_BIN := $(shell command -v uv 2> /dev/null)
CURRENT_UV_VERSION := $(if $(UV_BIN),$(word 2,$(shell uv --version 2> /dev/null)))

ensure-uv:
ifneq ($(CURRENT_UV_VERSION),$(UV_VERSION))
	@echo "Installing uv $(UV_VERSION) (found: $(or $(CURRENT_UV_VERSION),none))..."
	curl -LsSf https://astral.sh/uv/$(UV_VERSION)/install.sh | sh
endif

hooks:
	# install pre-commit hooks when not in CI
	@ if [ -z "$$CI" ]; then \
		uv run pre-commit install; \
	fi; \

install: ensure-uv hooks
	# install packages from lock file in local virtual environment
	@ echo installing package; \
	uv sync; \

lint:
	# run the linter hooks from pre-commit on all files
	@ echo linting all files; \
	uv run pre-commit run --all-files; \

unit:
	# run the test suite with all unit tests
	@ echo running unit tests; \
	uv run pytest -m 'not integration'; \

test:
	# run the unit and integration test suites
	@ echo running all tests; \
	uv run pytest; \

wheel:
	# build the python package
	@ echo building wheel; \
	uv build --wheel; \

image:
	# build the docker image
	@ echo building docker image mex-backend:${LATEST}; \
	docker build \
		--tag rki/mex-backend:${LATEST} \
		--tag rki/mex-backend:latest .; \

run: image
	# run the service as a docker container
	@ echo running docker container mex-backend:${LATEST}; \
	docker run \
		--publish 8080:8080 \
		rki/mex-backend:${LATEST}; \

start:
	# start the service using docker compose
	@ echo start mex-backend:${LATEST} with compose; \
	docker compose up --build --remove-orphans; \

docs:
	# use sphinx to auto-generate html docs from code
	@ echo generating docs; \
	uv run sphinx-apidoc -f -o docs/source mex; \
	uv run sphinx-build -aE -b dirhtml docs docs/dist; \
