.PHONY: help test-fast test test-race test-sherpa test-tools proto

help:
	@echo 'test-fast   Run audio and worker selection checks (limited scope)'
	@echo 'test        Run default Go tests, including local network/process tests'
	@echo 'test-race   Run default Go tests with the race detector'
	@echo 'test-sherpa Run nested workers/sherpa Go tests'
	@echo 'test-tools  Run Python experiment-tool correctness tests'
	@echo 'proto       Regenerate gRPC/Protobuf code from proto/tide/asr/v1/asr.proto'

test-fast:
	go test ./internal/audio ./internal/workerpool -count=1 -timeout=60s

test:
	go test ./... -count=1 -timeout=5m

test-race:
	go test -race -p=1 ./... -count=1 -timeout=5m

test-sherpa:
	cd workers/sherpa && go test ./... -count=1 -timeout=5m

test-tools:
	PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s docs/experiments/scripts -p 'test_*.py'
	@set -e; for d in experiments/*; do \
		if [ -d "$$d" ] && ls "$$d"/test_*.py >/dev/null 2>&1; then \
			PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s "$$d" -p 'test_*.py'; \
		fi; \
	done

proto:
	protoc --go_out=. --go_opt=paths=source_relative --go-grpc_out=. --go-grpc_opt=paths=source_relative proto/tide/asr/v1/asr.proto
