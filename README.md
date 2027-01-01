# gNMI Link Monitor

A gNMI telemetry monitor written in Go that streams interface state from Nokia SR Linux routers over TLS, detects link state transitions, publishes structured events and alerts to Apache Kafka (KRaft), and exposes Prometheus metrics for Grafana.

## Architecture

- **Containerlab topology (`gnmi-example-lab`)**: 3-node Nokia SR Linux (`24.10.1`) triangle (`srl1`–`srl3`, `172.20.20.11`–`.13:57400`) wired via `e1-1`/`e1-2`, plus the Go `collector` (`172.20.20.50:2112`).
- **Docker Compose stack**: Apache Kafka (`4.4.0`, KRaft mode), one-shot topic initializer (`kafka-init`), Kafka UI, Prometheus, and Grafana (with Prometheus datasource auto-provisioned).
- **Shared network**: All containers communicate over the `clab-mgmt` bridge (`172.20.20.0/24`); dynamic Compose IPs are constrained to `172.20.20.128/25` to avoid colliding with static lab node IPs.
- **gNMI & TLS**: `collector` subscribes in `STREAM` (`ON_CHANGE`, `JSON_IETF`) mode to `/interface[name=*]/oper-state` and `/interface[name=*]/admin-state`, verifies router certs against the lab CA (`deploy/containerlab/.tls/ca/ca.pem`), flattens SR Linux JSON container payloads into leaf events, and reconnects with exponential backoff.
- **Transition correlation**: Down transitions wait up to `500ms` so an out-of-order `admin-state: disable` notification downgrades alert severity from `critical` to `warning` (flushing immediately once `disable` arrives). Raw `telemetry.interfaces` updates and `gnmi_interface_oper_status` update immediately.

## Prerequisites

- Linux, or WSL2 with systemd
- Docker Engine installed natively
- Containerlab
- Go 1.25.5+
- Make

## Quickstart

```bash
git clone https://github.com/GioSDA/gnmi-link-monitor
cd gnmi-link-monitor
cp .env.example .env   # set GNMI_USER, GNMI_PASS, and GRAFANA_PASSWORD
make lab-up
```

`make lab-up` builds the collector image (`gnmi-kafka-collector:dev`), creates `clab-mgmt` if missing, generates a local lab CA under `deploy/containerlab/.tls/ca/` (reused across restarts), starts the Compose stack (waiting for Kafka health and topic creation), and deploys the Containerlab topology.

To tear everything down:

```bash
make lab-down
```

> Override `DOCKER` if your user runs Docker without `sudo`, e.g. `make DOCKER=docker lab-up`.

## Services & Endpoints

| Service | URL / Address | Notes |
| --- | --- | --- |
| Collector metrics & health | `http://localhost:2112` | `/metrics`, `/healthz`, `/readyz` |
| Prometheus | `http://localhost:9090` | Scrapes `172.20.20.50:2112` every `15s` |
| Grafana | `http://localhost:3000` | Login `admin` / `GRAFANA_PASSWORD` (default `admin`); Prometheus datasource is auto-provisioned at `http://prometheus:9090` |
| Kafka UI | `http://localhost:8080` | Cluster `lab` connected to `kafka:9092` |
| Kafka broker | `kafka:9092` (internal) / `localhost:29092` (external) | KRaft single-node broker; auto-create topics disabled |

## Kafka Topics

Created automatically by `kafka-init` (3 partitions, replication factor 1):

| Topic | Key | Description |
| --- | --- | --- |
| `telemetry.interfaces` | `<target>:<interface>` | Normalized gNMI leaf `UpdateEvent` records (both baseline sync and live updates) |
| `events.link` | `<target>:<interface>` | `LinkEvent` JSON emitted on `oper-state` transitions |
| `alerts` | `<target>:<interface>` | `Alert` JSON (`InterfaceDown`): `firing` (`warning` if admin-disabled, `critical` otherwise) or `resolved` (`info` severity) on recovery to `up` |
| `telemetry.bgp` | — | Reserved for Phase 2 (not yet produced) |

## Prometheus Metrics

- `gnmi_target_up{target}` — `1` when connected and synced, `0` otherwise
- `gnmi_interface_oper_status{target,interface}` — `1` when `up`, `0` otherwise
- `gnmi_link_transitions_total{target,interface,state}` — counter of interface state transitions
- `gnmi_updates_total{target}` — counter of emitted gNMI leaf updates
- `gnmi_reconnects_total{target}` — counter of gNMI stream reconnection attempts
- `kafka_messages_published_total{topic}` — counter of successful Kafka publishes
- `kafka_publish_errors_total{topic}` — counter of failed Kafka publishes

Standard Go runtime and process metrics are also exported on `/metrics`.

## Configuration

| Variable | Required | Default | Description |
| --- | --- | --- | --- |
| `GNMI_TARGETS` | Yes | — | Comma-separated `host:port` target list |
| `GNMI_USER` | Yes | — | gNMI username (sent in gRPC metadata) |
| `GNMI_PASS` | Yes | — | gNMI password (redacted in logs) |
| `GNMI_CA_FILE` | No | `""` | Path to PEM CA certificate (set to `/etc/ssl/certs/clab-ca.pem` in lab topology) |
| `GNMI_TLS_SKIP_VERIFY` | No | `false` | Skip TLS certificate verification (lab dev only) |
| `GNMI_INSECURE` | No | `false` | Use plaintext gRPC (e.g. SR Linux port `57401`); cannot be combined with TLS flags |
| `GNMI_SAMPLE_INTERVAL` | No | `10s` | Validated duration setting (default subscriptions currently use `ON_CHANGE`) |
| `KAFKA_BROKERS` | Yes | — | Comma-separated Kafka `host:port` seed brokers |
| `KAFKA_TOPIC_INTERFACES` | No | `telemetry.interfaces` | Topic for normalized interface telemetry |
| `KAFKA_TOPIC_BGP` | No | `telemetry.bgp` | Topic reserved for BGP telemetry |
| `KAFKA_TOPIC_LINK_EVENTS` | No | `events.link` | Topic for link state transition events |
| `KAFKA_TOPIC_ALERTS` | No | `alerts` | Topic for firing/resolved link alerts |
| `METRICS_ADDR` | No | `:2112` | HTTP listen address for `/metrics`, `/healthz`, `/readyz` |
| `LOG_LEVEL` | No | `info` | JSON log level (`debug`, `info`, `warn`, `error`) |
| `GRAFANA_PASSWORD` | No | `admin` | Admin password passed to Grafana in Docker Compose |

## Development

```bash
make build    # CGO_ENABLED=0 go build -o bin/collector ./cmd/collector
make test     # go test -race -shuffle=on ./cmd/... ./internal/... (runs without -race if no C compiler is available)
make lint     # golangci-lint run
make docker   # builds gnmi-kafka-collector:dev
```

> If a Containerlab runtime directory (`deploy/containerlab/clab-*/`) is present locally with restricted permissions, scope Go commands to `./cmd/... ./internal/...` or run `make lab-down` first.

## Project Layout

```text
cmd/collector/         Collector entrypoint and lifecycle wiring
internal/config/       Environment configuration loading, validation, and secret redaction
internal/gnmi/         TLS/auth credentials, path parsing, JSON_IETF leaf expansion, streaming client
internal/kafka/        Thin franz-go producer wrapper with Prometheus counters
internal/metrics/      Isolated Prometheus registry and /metrics, /healthz, /readyz HTTP server
internal/monitor/      Interface state tracker, transition delay correlation, Kafka forwarder
deploy/compose/        Kafka, Kafka UI, Prometheus, and Grafana stack + datasource provisioning
deploy/containerlab/   3-node Nokia SR Linux topology definition
```

## License

GNU General Public License v3.0 — see [LICENSE](LICENSE).
