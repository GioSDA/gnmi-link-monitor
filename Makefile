.PHONY: build test lint docker net-up cert-up lab-up lab-down

DOCKER    ?= sudo docker
CLAB_TOPO := deploy/containerlab/topology.clab.yml
CA_DIR    := deploy/containerlab/.tls/ca
MGMT_NET  := clab-mgmt
ENV_FLAG  := $(if $(wildcard .env),--env-file .env,)
COMPOSE   := $(DOCKER) compose $(ENV_FLAG) -f deploy/compose/docker-compose.yml

build:
	CGO_ENABLED=0 go build -o bin/collector ./cmd/collector

test:
	go test -race ./...

lint:
	golangci-lint run

docker:
	$(DOCKER) build -t gnmi-kafka-collector:dev .

net-up:
	@$(DOCKER) network inspect $(MGMT_NET) >/dev/null 2>&1 || \
		$(DOCKER) network create \
			--subnet 172.20.20.0/24 \
			--gateway 172.20.20.1 \
			--ip-range 172.20.20.128/25 \
			$(MGMT_NET)

cert-up:
	@test -f $(CA_DIR)/ca.pem && test -f $(CA_DIR)/ca.key || \
		(mkdir -p $(CA_DIR) && \
		containerlab tools cert ca create -p $(CA_DIR) --cn "gnmi-example-lab lab CA" && \
		chmod 600 $(CA_DIR)/ca.key && \
		chmod 644 $(CA_DIR)/ca.pem)

lab-up: docker net-up cert-up
	$(COMPOSE) up -d --force-recreate --wait
	@set -a && { [ ! -f .env ] || . ./.env; } && set +a && \
		: "$${GNMI_USER:?GNMI_USER must be set in .env or environment}" && \
		: "$${GNMI_PASS:?GNMI_PASS must be set in .env or environment}" && \
		sudo -E containerlab deploy -t $(CLAB_TOPO)

lab-down:
	-$(COMPOSE) down
	-sudo containerlab destroy -t $(CLAB_TOPO) --cleanup
	-@$(DOCKER) network rm $(MGMT_NET) >/dev/null 2>&1 || true
