# Project variables
PROJECT_NAME := terraform-provider-cloudsigma
PKG_NAME = cloudsigma

# Build variables
.DEFAULT_GOAL = test
BUILD_DIR := build
TOOLS_DIR := $(shell pwd)/tools
TOOLS_BIN_DIR := ${TOOLS_DIR}/bin
DEV_GOARCH := $(shell go env GOARCH)
DEV_GOOS := $(shell go env GOOS)
EXE =
ifeq ($(DEV_GOOS),windows)
EXE = .exe
endif


## tools: Install required tooling.
.PHONY: tools
tools:
	@echo "==> Installing required tooling..."
	@cd ${TOOLS_DIR} && GOBIN=${TOOLS_BIN_DIR} go install github.com/git-chglog/git-chglog/cmd/git-chglog
	@cd ${TOOLS_DIR} && GOBIN=${TOOLS_BIN_DIR} go install github.com/golangci/golangci-lint/cmd/golangci-lint
	@cd ${TOOLS_DIR} && GOBIN=${TOOLS_BIN_DIR} go install github.com/hashicorp/terraform-plugin-docs/cmd/tfplugindocs

## clean: Delete the build directory.
.PHONY: clean
clean:
	@echo "==> Removing '$(BUILD_DIR)' directory..."
	@rm -rf $(BUILD_DIR)

## lint: Lint code with golangci-lint.
.PHONY: lint
lint:
	@echo "==> Linting code with 'golangci-lint'..."
	@${TOOLS_BIN_DIR}/golangci-lint run

## test: Run all unit tests.
.PHONY: test
test:
	@echo "==> Running unit tests..."
	@mkdir -p $(BUILD_DIR)
	@go test -count=1 -v -cover -coverprofile=$(BUILD_DIR)/coverage.out -parallel=4 ./...

## testacc: Run all acceptance tests.
.PHONY: testacc
testacc:
	@echo "==> Running acceptance tests..."
	@mkdir -p $(BUILD_DIR)
	TF_ACC=1 go test -count=1 -parallel=4 -v -cover -coverprofile=$(BUILD_DIR)/coverage-with-acceptance.out -timeout 120m ./...

## sweep: Run sweepers to cleanup leftover infrastructure after acceptance tests.
.PHONY: sweep
sweep:
	@echo "==> Running sweepers to cleanup leftover infrastructure..."
	@echo "    WARNING: This will destroy infrastructure. Use only in development accounts."
	@echo ""
	@go test -count=1 -v ./internal/provider -sweep=testacc

## build: Build binary for default local system's operating system and architecture.
.PHONY: build
build:
	@echo "==> Building binary..."
	@echo "    running go build for GOOS=$(DEV_GOOS) GOARCH=$(DEV_GOARCH)"
	@go build -o $(BUILD_DIR)/$(PROJECT_NAME)$(EXE) main.go

## install-local: Install provider binary into Terraform's local plugin directory (~/.terraform.d/plugins).
LOCAL_VERSION ?= 2.10.0
LOCAL_PLUGIN_DIR := $(HOME)/.terraform.d/plugins/registry.terraform.io/prorocketeers/cloudsigma/$(LOCAL_VERSION)/$(DEV_GOOS)_$(DEV_GOARCH)
.PHONY: install-local
install-local:
	@echo "==> Installing $(PROJECT_NAME) v$(LOCAL_VERSION) to $(LOCAL_PLUGIN_DIR)..."
	@mkdir -p $(LOCAL_PLUGIN_DIR)
	@go build -ldflags="-X main.version=$(LOCAL_VERSION)" -o $(LOCAL_PLUGIN_DIR)/$(PROJECT_NAME)_v$(LOCAL_VERSION)$(EXE) .

## docs: Generate and validate provider documentation with tfplugindocs.
.PHONY: docs
docs:
	@echo "==> Generating and validating provider documentation..."
	@rm -f docs/data-sources/*.md
	@rm -f docs/guides/*.md
	@rm -f docs/resources/*.md
	@rm -f docs/index.md
	@${TOOLS_BIN_DIR}/tfplugindocs generate
	@${TOOLS_BIN_DIR}/tfplugindocs validate


help: Makefile
	@echo "Usage: make <command>"
	@echo ""
	@echo "Commands:"
	@sed -n 's/^##//p' $< | column -t -s ':' |  sed -e 's/^/ /'
