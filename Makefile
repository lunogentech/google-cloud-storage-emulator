# Go is not required on the host: every target runs in Docker.
GO_IMAGE ?= golang:1.27
IMAGE    ?= gcs-emulator:dev
GO = docker run --rm -u $(shell id -u):$(shell id -g) -v "$(CURDIR)":/src -w /src \
	-e HOME=/tmp -e GOCACHE=/src/.cache/build -e GOMODCACHE=/src/.cache/mod $(GO_IMAGE)

.PHONY: check test fmt image matrix discovery protos

check: ## formatting, vet and race-enabled tests
	$(GO) sh -c 'test -z "$$(gofmt -l cmd internal test)" && go vet ./... && go test -race ./...'

test:
	$(GO) go test ./...

fmt:
	$(GO) gofmt -w cmd internal test

image:
	docker build -t $(IMAGE) .

matrix: ## run the official client libraries against the emulator; one of them: test/matrix/run.sh python
	test/matrix/run.sh

discovery: ## refresh the API description snapshot
	curl -sSf 'https://storage.googleapis.com/$$discovery/rest?version=v1' | python3 -c 'import json,sys; json.dump(json.load(sys.stdin), sys.stdout, indent=1, sort_keys=True); print()' > internal/discovery/storage-v1.json.tmp
	mv internal/discovery/storage-v1.json.tmp internal/discovery/storage-v1.json

protos: ## regenerate the gRPC API; the googleapis commit is pinned in the Dockerfile
	docker build -q --output internal/gen internal/gen
