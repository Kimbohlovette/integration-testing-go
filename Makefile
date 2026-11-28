# Everything here is a short alias for a command you can also run by hand.

.PHONY: test e2e up down generate lint

# The integration tests. They need Docker running.
test:
	go test -race -count=1 ./...

# Start the whole shop, wait until it's ready, then run the end-to-end test.
e2e: up
	go test -tags e2e -count=1 -v ./e2e

up:
	docker compose up --build --wait

down:
	docker compose down --volumes

# Regenerate gen/ from proto/. Needs buf: https://buf.build/docs/cli/installation/
generate:
	go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.12
	go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.6.2
	buf generate

lint:
	go vet ./...
	buf lint
	buf format --diff --exit-code
