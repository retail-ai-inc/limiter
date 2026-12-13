.PHONY: test vet bench build
test:
	go test -race ./...
vet:
	go vet ./...
bench:
	go test -run '^$$' -bench . -benchmem -cpu=1,8 -benchtime=500ms -count=3 -p=1 ./internal/bucket ./internal/server ./client
build:
	go build -o bin/limiter ./cmd/limiter
