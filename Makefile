VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
BUILD_TIME ?= $(shell date -u +%Y-%m-%dT%H:%M:%SZ)
LDFLAGS := -s -w -X main.version=$(VERSION) -X main.buildTime=$(BUILD_TIME) -X main.commit=$(shell git rev-parse --short HEAD 2>/dev/null || echo unknown)

.PHONY: build clean test docker install build-linux build-linux-arm64 build-all build-xbctl build-linux-node build-linux-xbctl fast-release

# Build for current platform
build:
	go build -ldflags "$(LDFLAGS)" -tags "with_quic with_utls with_wireguard with_clash_api" -o mi-node ./cmd/mi-node

build-xbctl:
	go build -ldflags "$(LDFLAGS)" -o xbctl ./cmd/xbctl

# Keep the existing entry points, and let CI run the two components independently.
ARCH ?= amd64
build-linux:
	$(MAKE) ARCH=amd64 build-linux-node build-linux-xbctl

build-linux-arm64:
	$(MAKE) ARCH=arm64 build-linux-node build-linux-xbctl

build-linux-node:
	CGO_ENABLED=0 GOOS=linux GOARCH=$(ARCH) go build -ldflags "$(LDFLAGS)" -tags "with_quic with_utls with_wireguard with_acme with_clash_api" -o mi-node-linux-$(ARCH) ./cmd/mi-node

build-linux-xbctl:
	CGO_ENABLED=0 GOOS=linux GOARCH=$(ARCH) go build -ldflags "$(LDFLAGS)" -o xbctl-linux-$(ARCH) ./cmd/xbctl

# Example: make fast-release ARGS="--dry-run --allow-dirty"
fast-release:
	go run ./scripts/fast-release.go $(ARGS)

# Build all platforms
build-all: build-linux build-linux-arm64

# Run tests
test:
	go test -v -race -count=1 ./internal/...

# Clean build artifacts
clean:
	rm -f mi-node mi-node-linux-* xbctl xbctl-linux-*

# Build Docker image
docker:
	docker build -t mi-node:$(VERSION) -t mi-node:latest .

# Install to system (single node, legacy compat)
install: build
	sudo cp mi-node /usr/local/bin/
	sudo mkdir -p /etc/mi-node
	@if [ ! -f /etc/mi-node/config.yml ]; then \
		sudo cp config.yml.example /etc/mi-node/config.yml; \
		echo "Config copied to /etc/mi-node/config.yml - please edit it"; \
	fi
