KUBECONFIG_PATH := $(if $(KUBECONFIG),$(KUBECONFIG),${PWD}/kubeconfig)
KUBECONFIG_FILES := $(subst :, ,$(KUBECONFIG_PATH))
MISSING_KUBECONFIG_FILES := $(filter-out $(wildcard $(KUBECONFIG_FILES)),$(KUBECONFIG_FILES))
CONFIG_FILE := ./etc/debug-config.yaml
GIN_MODE ?= debug
CACHE_DIR := $(PWD)/.cache
GOCACHE ?= $(CACHE_DIR)/go-build
GOLANGCI_LINT_CACHE ?= $(CACHE_DIR)/golangci-lint
SNAPSHOT_AGENT_IMAGE ?= crater-node-snapshot-agent:spike
SNAPSHOT_AGENT_NERDCTL_VERSION := 2.1.2
SNAPSHOT_AGENT_NERDCTL_ARCHIVE_SHA256 := 1a08c35d16a0db0b4ac298adb8e4dab4293803d492cbba7aaf862a48a04c463d
SNAPSHOT_AGENT_NERDCTL_LICENSE_SHA256 := cfc7749b96f63bd31c3c42b5c471bf756814053e847c10f3eb003417bc523d30
SNAPSHOT_AGENT_NERDCTL_NOTICE_SHA256 := ff833970ecea8008091acd1b4d3eb5d87561acb7d4a364eab48ff8a1f2b759a6
SNAPSHOT_AGENT_CA_CERTIFICATES ?= /etc/ssl/certs/ca-certificates.crt

export GOCACHE
export GOLANGCI_LINT_CACHE

# Version information for development builds
# DEV_APP_VERSION ?= 1234567
# DEV_COMMIT_SHA ?= 1234567890abcdef1234567890abcdef12345678
# DEV_BUILD_TYPE ?= development
# DEV_BUILD_TIME ?= $(shell date -u +%Y-%m-%dT%H:%M:%SZ)
# Version information for release builds
DEV_APP_VERSION ?= 1.1.1
DEV_COMMIT_SHA ?= 568788e23a3e72218235e4852ad76f7e56c9c2dc
DEV_BUILD_TYPE ?= release
DEV_BUILD_TIME ?= $(shell date -u +%Y-%m-%dT%H:%M:%SZ)

# Version information flags
VERSION_LDFLAGS := -X main.AppVersion=$(DEV_APP_VERSION) \
                   -X main.CommitSHA=$(DEV_COMMIT_SHA) \
                   -X main.BuildType=$(DEV_BUILD_TYPE) \
                   -X main.BuildTime=$(DEV_BUILD_TIME)

# 颜色定义
RED := \033[31m
GREEN := \033[32m
YELLOW := \033[33m
BLUE := \033[34m
MAGENTA := \033[35m
CYAN := \033[36m
WHITE := \033[37m
RESET := \033[0m

ifneq ($(strip $(MISSING_KUBECONFIG_FILES)),)
$(warning KUBECONFIG file(s) not found: $(MISSING_KUBECONFIG_FILES))
$(warning Please ensure the kubeconfig file exists or set KUBECONFIG environment variable)
endif

# go-install-tool will 'go install' any package with custom target and name of binary, if it doesn't exist
# $1 - target path with name of binary
# $2 - package url which can be installed
# $3 - specific version of package
define go-install-tool
@[ -f "$(1)-$(3)" ] || { \
set -e; \
package=$(2)@$(3) ;\
echo "Downloading $${package}" ;\
rm -f $(1) || true ;\
GOBIN=$(LOCALBIN) go install $${package} ;\
mv $(1) $(1)-$(3) ;\
} ;\
ln -sf $(1)-$(3) $(1)
endef

##@ General

# The help target prints out all targets with their descriptions organized
# beneath their categories. The categories are represented by '##@' and the
# target descriptions by '##'. The awk commands is responsible for reading the
# entire set of makefiles included in this invocation, looking for lines of the
# file as xyz: ## something, and then pretty-format the target and help. Then,
# if there's a line with ##@ something, that gets pretty-printed as a category.
# More info on the usage of ANSI control characters for terminal formatting:
# https://en.wikipedia.org/wiki/ANSI_escape_code#SGR_parameters
# More info on the awk command:
# http://linuxcommand.org/lc3_adv_awk.php

.PHONY: help
help: ## Display this help.
	@awk 'BEGIN {FS = ":.*##"; printf "\nUsage:\n  make \033[36m<target>\033[0m\n"} /^[a-zA-Z_0-9-]+:.*?##/ { printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2 } /^##@/ { printf "\n\033[1m%s\033[0m\n", substr($$0, 5) } ' $(MAKEFILE_LIST)

.PHONY: show-kubeconfig
show-kubeconfig: ## Display current KUBECONFIG path
	@echo "$(CYAN)KUBECONFIG environment variable:$(RESET) $(if $(KUBECONFIG),$(KUBECONFIG),$(YELLOW)Not set$(RESET))"
	@echo "$(CYAN)Using KUBECONFIG path:$(RESET) $(KUBECONFIG_PATH)"
	@printf '%s\n' "$(KUBECONFIG_PATH)" | tr ':' '\n' | while IFS= read -r path; do \
		if [ -f "$$path" ]; then \
			echo "$(GREEN)✅ KUBECONFIG file exists:$(RESET) $$path"; \
		else \
			echo "$(RED)❌ KUBECONFIG file does NOT exist:$(RESET) $$path"; \
		fi; \
	done
	@if command -v kubectl >/dev/null 2>&1; then \
		echo "$(CYAN)Current Kubernetes context:$(RESET) $$(KUBECONFIG="$(KUBECONFIG_PATH)" kubectl config current-context 2>/dev/null || echo "$(YELLOW)Unavailable$(RESET)")"; \
	else \
		echo "$(YELLOW)kubectl not found; cannot display current Kubernetes context$(RESET)"; \
	fi

.PHONY: prepare
prepare: ## Prepare development environment with updated configs
	@echo "$(BLUE)Preparing development environment...$(RESET)"
	@if [ ! -f .debug.env ]; then \
		echo "$(YELLOW)Creating .debug.env file...$(RESET)"; \
		echo 'CRATER_BE_PORT=:8088' > .debug.env; \
		echo '# Storage server (optional for local debug)' >> .debug.env; \
		echo '# CRATER_STORAGE_PORT=7320' >> .debug.env; \
		echo '# CRATER_STORAGE_ROOT=./storage-data' >> .debug.env; \
		echo "$(GREEN)✅ .debug.env created successfully!$(RESET)"; \
	else \
		echo "$(GREEN)✅ .debug.env already exists$(RESET)"; \
	fi

##@ Development

.PHONY: fmt
fmt:
	@echo "$(BLUE)Formatting code...$(RESET)"
	go fmt ./...

.PHONY: vet
vet: fmt ## Run go vet.
	@echo "$(BLUE)Running go vet...$(RESET)"
	go vet ./...

.PHONY: imports
imports: goimports ## Run goimports on all go files.
	@echo "$(BLUE)Running goimports...$(RESET)"
	$(GOIMPORTS) -w -local github.com/raids-lab/crater .

# if $(GOIMPORTS) -l -local github.com/raids-lab/crater .go, then error
.PHONY: import-check
import-check: goimports ## Check if goimports is needed.
	@echo "$(BLUE)Checking imports...$(RESET)"
	@if [ -n "$$($(GOIMPORTS) -l -local github.com/raids-lab/crater .)" ]; then \
		echo "$(RED)❌ goimports needs to be run, please run 'make imports'$(RESET)"; \
		exit 1; \
	else \
		echo "$(GREEN)✅ Imports are properly formatted$(RESET)"; \
	fi

.PHONY: lint
lint: lint-full lint-diff
	@echo "$(BLUE)Lint finished.$(RESET)"

.PHONY: lint-full
lint-full: golangci-lint
	@echo "$(BLUE)Linting full codebase (ignore deprecated)...$(RESET)"
	$(GOLANGCI_LINT) run \
		-c .golangci-full.yml\
		--timeout 5m

.PHONY: lint-diff
lint-diff: golangci-lint
	@echo "$(BLUE)Linting changed code (ignore deprecated)...$(RESET)"
	$(GOLANGCI_LINT) run \
		-c .golangci-diff.yml\
		--new-from-rev=upstream/main \
		--timeout 5m

.PHONY: curd
curd: ## Generate Gorm CURD code.
	@echo "$(MAGENTA)Generating CURD code...$(RESET)"
	go run cmd/gorm-gen/curd/generate.go
	@echo "$(GREEN)✅ CURD code generated successfully$(RESET)"

.PHONY: migrate
migrate: ## Migrate database.
	@echo "$(MAGENTA)Migrating database...$(RESET)"
	go run cmd/gorm-gen/models/migrate.go
	@echo "$(GREEN)✅ Database migration completed$(RESET)"

.PHONY: docs
docs: swaggo ## Generate docs docs.
	@echo "$(MAGENTA)Generating swagger docs...$(RESET)"
	$(SWAGGO) init -g cmd/crater/main.go -q --parseInternal --parseDependency
	@echo "$(GREEN)✅ Swagger docs generated$(RESET)"

.PHONY: run
run: prepare show-kubeconfig fmt docs imports ## Run a controller from your host.
	@echo "$(GREEN)🚀 Starting crater backend server...$(RESET)"
	GIN_MODE="$(GIN_MODE)" KUBECONFIG="$(KUBECONFIG_PATH)" go run -ldflags="$(VERSION_LDFLAGS)" cmd/crater/main.go

.PHONY: pre-commit-check
pre-commit-check: lint docs test-tensorboard-launcher test-job-sessions test-snapshot-agent test-snapshot-backend ## Run lint, docs and isolated tests.

.PHONY: test-tensorboard-launcher
test-tensorboard-launcher: ## Test the embedded launcher with Python 3 (standard library only).
	python3 -B -m unittest discover -s internal/service/tensorboard -p 'launcher_test.py' -v

.PHONY: test-job-sessions
test-job-sessions: ## Test job sessions and browser/native request compatibility without infrastructure.
	go test -race ./pkg/jobsession ./pkg/jobexec ./internal/service/vcjob
	# Test request parsing separately from service initialization and its database migration.
	go test -race ./internal/middleware/jwt_request.go ./internal/middleware/jwt_request_test.go

.PHONY: test-snapshot-agent
test-snapshot-agent: ## Test the node snapshot agent without cluster or runtime access.
	go test -race ./internal/snapshotagent ./cmd/node-snapshot-agent

.PHONY: test-snapshot-backend
test-snapshot-backend: ## Test automatic Snapshot backend logic without database or cluster access.
	go test -race ./dao/model ./pkg/utils ./pkg/config ./internal/snapshotauth ./pkg/packer
	go test -race \
		./internal/service/image_build_service.go \
		./internal/service/snapshot_agent_service.go \
		./internal/service/snapshot_service.go \
		./internal/service/snapshot_query_service.go \
		./internal/service/image_build_service_test.go \
		./internal/service/snapshot_agent_service_test.go \
		./internal/service/snapshot_service_test.go \
		./internal/service/snapshot_query_service_test.go
	CRATER_DEBUG_CONFIG_PATH="$(CURDIR)/etc/example-config.yaml" go test -race \
		./pkg/reconciler/build-reconciler.go \
		./pkg/reconciler/build-reconciler_test.go
	go test ./cmd/gorm-gen/models -run '^TestSnapshot(Operation|AgentStatus)MigrationAndRollback$$' -count=1

##@ Build

.PHONY: build
build: fmt lint docs ## Build manager binary.
	@echo "$(YELLOW)🔨 Building controller binary...$(RESET)"
	go build -ldflags="-w -s $(VERSION_LDFLAGS)" -o bin/controller cmd/crater/main.go
	@echo "$(GREEN)✅ Controller binary built successfully: bin/controller$(RESET)"

.PHONY: build-migrate
build-migrate: fmt lint ## Build migration binary.
	@echo "$(YELLOW)🔨 Building migration binary...$(RESET)"
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o bin/migrate cmd/gorm-gen/models/migrate.go
	@echo "$(GREEN)✅ Migration binary built successfully: bin/migrate$(RESET)"

.PHONY: build-model-metadata-refresh
build-model-metadata-refresh: fmt lint ## Build model metadata refresh binary.
	@echo "$(YELLOW)Building model metadata refresh binary...$(RESET)"
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o bin/model-metadata-refresh cmd/model-metadata-refresh/main.go
	@echo "$(GREEN)Model metadata refresh binary built successfully: bin/model-metadata-refresh$(RESET)"

.PHONY: build-snapshot-agent
build-snapshot-agent: fmt ## Build the node snapshot agent binary.
	@echo "$(YELLOW)Building node snapshot agent binary...$(RESET)"
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath \
		-ldflags="-s -w -X main.AgentVersion=$(DEV_APP_VERSION)" \
		-o bin/node-snapshot-agent ./cmd/node-snapshot-agent
	@echo "$(GREEN)Node snapshot agent binary built successfully: bin/node-snapshot-agent$(RESET)"

.PHONY: prepare-snapshot-agent-nerdctl
prepare-snapshot-agent-nerdctl: ## Download the pinned nerdctl binary for the node snapshot agent image.
	@set -eu; \
	mkdir -p "$(LOCALBIN)"; \
	archive="$(LOCALBIN)/nerdctl-$(SNAPSHOT_AGENT_NERDCTL_VERSION)-linux-amd64.tar.gz"; \
	license="$(LOCALBIN)/nerdctl-$(SNAPSHOT_AGENT_NERDCTL_VERSION)-LICENSE"; \
	notice="$(LOCALBIN)/nerdctl-$(SNAPSHOT_AGENT_NERDCTL_VERSION)-NOTICE"; \
	download_verified() { \
		destination="$$1"; \
		expected_sha256="$$2"; \
		url="$$3"; \
		if [ ! -f "$${destination}" ] || ! echo "$${expected_sha256}  $${destination}" | sha256sum --check --status; then \
			temporary="$${destination}.download"; \
			rm -f "$${temporary}"; \
			curl --fail --location --silent --show-error --retry 3 --retry-delay 2 \
				-o "$${temporary}" "$${url}"; \
			echo "$${expected_sha256}  $${temporary}" | sha256sum --check --status; \
			mv "$${temporary}" "$${destination}"; \
		fi; \
		echo "$${expected_sha256}  $${destination}" | sha256sum --check --status; \
	}; \
	download_verified "$${archive}" "$(SNAPSHOT_AGENT_NERDCTL_ARCHIVE_SHA256)" \
		"https://github.com/containerd/nerdctl/releases/download/v$(SNAPSHOT_AGENT_NERDCTL_VERSION)/nerdctl-$(SNAPSHOT_AGENT_NERDCTL_VERSION)-linux-amd64.tar.gz"; \
	download_verified "$${license}" "$(SNAPSHOT_AGENT_NERDCTL_LICENSE_SHA256)" \
		"https://raw.githubusercontent.com/containerd/nerdctl/v$(SNAPSHOT_AGENT_NERDCTL_VERSION)/LICENSE"; \
	download_verified "$${notice}" "$(SNAPSHOT_AGENT_NERDCTL_NOTICE_SHA256)" \
		"https://raw.githubusercontent.com/containerd/nerdctl/v$(SNAPSHOT_AGENT_NERDCTL_VERSION)/NOTICE"; \
	tar -xzf "$${archive}" -C "$(LOCALBIN)" nerdctl; \
	chmod 0555 "$(LOCALBIN)/nerdctl"
	@echo "$(GREEN)Pinned nerdctl $(SNAPSHOT_AGENT_NERDCTL_VERSION) prepared: bin/nerdctl$(RESET)"

.PHONY: prepare-snapshot-agent-rootfs
prepare-snapshot-agent-rootfs: build-snapshot-agent prepare-snapshot-agent-nerdctl ## Assemble the minimal node snapshot agent image filesystem.
	@set -eu; \
	test -s "$(SNAPSHOT_AGENT_CA_CERTIFICATES)"; \
	rootfs="$$(mktemp -d)"; \
	trap 'rm -rf "$${rootfs}"' EXIT; \
	chmod 0755 "$${rootfs}"; \
	install -d -m 1777 "$${rootfs}/tmp"; \
	install -D -m 0555 "$(LOCALBIN)/node-snapshot-agent" "$${rootfs}/usr/local/bin/node-snapshot-agent"; \
	install -D -m 0555 "$(LOCALBIN)/nerdctl" "$${rootfs}/usr/local/bin/nerdctl"; \
	install -D -m 0444 "$(SNAPSHOT_AGENT_CA_CERTIFICATES)" "$${rootfs}/etc/ssl/certs/ca-certificates.crt"; \
	install -D -m 0444 LICENSE "$${rootfs}/usr/share/doc/crater/LICENSE"; \
	install -D -m 0444 NOTICE "$${rootfs}/usr/share/doc/crater/NOTICE"; \
	install -D -m 0444 "$(LOCALBIN)/nerdctl-$(SNAPSHOT_AGENT_NERDCTL_VERSION)-LICENSE" "$${rootfs}/usr/share/doc/nerdctl/LICENSE"; \
	install -D -m 0444 "$(LOCALBIN)/nerdctl-$(SNAPSHOT_AGENT_NERDCTL_VERSION)-NOTICE" "$${rootfs}/usr/share/doc/nerdctl/NOTICE"; \
	tar --sort=name --mtime='UTC 1970-01-01' --owner=0 --group=0 --numeric-owner \
		-C "$${rootfs}" -czf "$(LOCALBIN)/node-snapshot-agent-rootfs.tar.gz" .; \
	image_context="$(LOCALBIN)/node-snapshot-agent-image-context"; \
	mkdir -p "$${image_context}"; \
	cp "$(LOCALBIN)/node-snapshot-agent-rootfs.tar.gz" "$${image_context}/node-snapshot-agent-rootfs.tar.gz"
	@echo "$(GREEN)Node snapshot agent root filesystem prepared: bin/node-snapshot-agent-rootfs.tar.gz$(RESET)"

.PHONY: build-snapshot-agent-image
build-snapshot-agent-image: prepare-snapshot-agent-rootfs ## Build the local-only node snapshot agent spike image.
	@echo "$(YELLOW)Building node snapshot agent image: $(SNAPSHOT_AGENT_IMAGE)$(RESET)"
	docker build --network=none --platform=linux/amd64 \
		-f node-snapshot-agent.Dockerfile \
		-t "$(SNAPSHOT_AGENT_IMAGE)" "$(LOCALBIN)/node-snapshot-agent-image-context"
	@echo "$(GREEN)Node snapshot agent image built successfully: $(SNAPSHOT_AGENT_IMAGE)$(RESET)"

##@ Development Tools

## Location to install tools to
LOCALBIN ?= $(PWD)/bin
$(LOCALBIN):
	mkdir -p $(LOCALBIN) $(GOCACHE) $(GOLANGCI_LINT_CACHE)

## Tool Binaries
GOLANGCI_LINT ?= $(LOCALBIN)/golangci-lint
GOIMPORTS ?= $(LOCALBIN)/goimports
SWAGGO ?= $(LOCALBIN)/swag
HACK_DIR ?= $(PWD)/hack

## Tool Versions
GOLANGCI_LINT_VERSION ?= v2.6.2
SWAGGO_VERSION ?= v1.16.6
GOIMPORTS_VERSION ?= v0.28.0

.PHONY: golangci-lint
golangci-lint: $(GOLANGCI_LINT) ## Install golangci-lint
$(GOLANGCI_LINT): $(LOCALBIN)
	$(call go-install-tool,$(GOLANGCI_LINT),github.com/golangci/golangci-lint/v2/cmd/golangci-lint,$(GOLANGCI_LINT_VERSION))

.PHONY: goimports
goimports: $(GOIMPORTS) ## Install goimports
$(GOIMPORTS): $(LOCALBIN)
	$(call go-install-tool,$(GOIMPORTS),golang.org/x/tools/cmd/goimports,$(GOIMPORTS_VERSION))

.PHONY: swaggo
swaggo: $(SWAGGO) ## Install swaggo
$(SWAGGO): $(LOCALBIN)
	$(call go-install-tool,$(SWAGGO),github.com/swaggo/swag/cmd/swag,$(SWAGGO_VERSION))

.PHONY: run-storage
run-storage: prepare fmt imports ## Run storage server from backend module.
	@echo "$(GREEN)Starting crater storage server...$(RESET)"
	GIN_MODE="$(GIN_MODE)" go run -ldflags="$(VERSION_LDFLAGS)" cmd/storage-server/main.go

.PHONY: build-storage
build-storage: fmt lint ## Build storage server binary.
	@echo "$(YELLOW)Building storage server binary...$(RESET)"
	go build -ldflags="-w -s $(VERSION_LDFLAGS)" -o bin/storage-server cmd/storage-server/main.go
	go build -ldflags="-w -s $(VERSION_LDFLAGS)" -o bin/model-dataset-governance cmd/model-dataset-governance/main.go
	@echo "$(GREEN)Storage server binary built successfully: bin/storage-server$(RESET)"
