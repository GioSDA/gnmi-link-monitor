.PHONY: build test lint docker net-up cert-up lab-up lab-down

DOCKER    ?= sudo docker
CLAB_TOPO := deploy/containerlab/topology.clab.yml
CA_DIR    := deploy/containerlab/.tls/ca
MGMT_NET  := clab-mgmt
GO_PKGS   := ./cmd/... ./internal/...
ENV_FLAG  := $(if $(wildcard .env),--env-file .env,)
COMPOSE   := $(DOCKER) compose $(ENV_FLAG) -f deploy/compose/docker-compose.yml
LOAD_ENV  := set -a && { [ ! -f .env ] || . ./.env; } && set +a && \
	: "$${GNMI_USER:?GNMI_USER must be set in .env or environment}" && \
	: "$${GNMI_PASS:?GNMI_PASS must be set in .env or environment}"

build:
	CGO_ENABLED=0 go build -o bin/collector ./cmd/collector

test:
	@cc="$$(go env CC)"; \
	if [ -n "$$cc" ] && command -v "$$cc" >/dev/null 2>&1; then \
		CGO_ENABLED=1 go test -race -shuffle=on $(GO_PKGS); \
	else \
		echo "note: C compiler '$${cc:-cc}' not found; running tests without -race" >&2; \
		go test -shuffle=on $(GO_PKGS); \
	fi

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

lab-up:
	@$(LOAD_ENV)
	$(MAKE) docker net-up cert-up
	$(COMPOSE) up -d --force-recreate --wait
	@$(LOAD_ENV) && sudo -E containerlab deploy -t $(CLAB_TOPO)

lab-down:
	-sudo containerlab destroy -t $(CLAB_TOPO) --cleanup
	-$(COMPOSE) down
	-@$(DOCKER) network rm $(MGMT_NET) >/dev/null 2>&1 || true
