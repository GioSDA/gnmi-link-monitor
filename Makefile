.PHONY: build test lint docker lab-up lab-down

build:
	CGO_ENABLED=0 go build -o bin/collector ./cmd/collector

test:
	go test -race ./...

lint:
	golangci-lint run

docker:
	docker build -t gnmi-kafka-collector:dev .

lab-up: docker
	sudo -E containerlab deploy -t deploy/containerlab/topology.clab.yml

lab-down:
	sudo containerlab destroy -t deploy/containerlab/topology.clab.yml --cleanup