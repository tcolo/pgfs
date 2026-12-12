VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)

.PHONY: build test race vet clean dist

build:
	go build -ldflags "-X main.version=$(VERSION)" -o bin/pgfs ./cmd/pgfs

vet:
	go vet ./...

test:
	go test -count=1 ./...

race:
	go test -race -count=1 ./...

clean:
	rm -rf bin

dist:
	for t in linux/amd64 linux/arm64 darwin/amd64 darwin/arm64; do \
		GOOS=$${t%/*} GOARCH=$${t#*/} go build -ldflags "-X main.version=$(VERSION)" -o bin/pgfs-$${t%/*}-$${t#*/} ./cmd/pgfs || exit 1; \
	done
