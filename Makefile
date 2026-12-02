VERSION    ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo v1.0.0)
GIT_COMMIT := $(shell git rev-parse --short HEAD 2>/dev/null || echo local)
BUILD_TIME := $(shell date -u +"%Y-%m-%dT%H:%M:%SZ" 2>/dev/null || echo unknown)
LDFLAGS    := -s -w -X server-center/pkg/version.Version=$(VERSION) -X server-center/pkg/version.GitCommit=$(GIT_COMMIT) -X server-center/pkg/version.BuildTime=$(BUILD_TIME)
DIST_DIR   := dist

.PHONY: all web fmt lint test vet build-linux build-linux-arm64 build-windows checksums clean

all: web lint test vet build-linux build-windows checksums

web:
	pnpm install --frozen-lockfile && pnpm --dir web run build

fmt:
	pnpm run format

lint:
	pnpm run lint

test:
	go test -count=1 ./...

vet:
	go vet ./...
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go vet ./...

build-linux:
	mkdir -p $(DIST_DIR)
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="$(LDFLAGS)" -o $(DIST_DIR)/server-center-linux-amd64 ./center/cmd/center
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="$(LDFLAGS)" -o $(DIST_DIR)/server-agent-linux-amd64  ./agent/cmd/agent

build-linux-arm64:
	mkdir -p $(DIST_DIR)
	CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -trimpath -ldflags="$(LDFLAGS)" -o $(DIST_DIR)/server-center-linux-arm64 ./center/cmd/center
	CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -trimpath -ldflags="$(LDFLAGS)" -o $(DIST_DIR)/server-agent-linux-arm64  ./agent/cmd/agent

build-windows:
	mkdir -p $(DIST_DIR)
	CGO_ENABLED=0 GOOS=windows GOARCH=amd64 go build -trimpath -ldflags="$(LDFLAGS)" -o $(DIST_DIR)/server-center-windows-amd64.exe ./center/cmd/center
	CGO_ENABLED=0 GOOS=windows GOARCH=amd64 go build -trimpath -ldflags="$(LDFLAGS)" -o $(DIST_DIR)/server-agent-windows-amd64.exe  ./agent/cmd/agent

checksums:
	cd $(DIST_DIR) && for f in server-center-* server-agent-*; do \
		case "$$f" in *.sha256) continue ;; esac; \
		[ -f "$$f" ] && sha256sum "$$f" > "$$f.sha256"; \
	done

clean:
	rm -rf $(DIST_DIR)
