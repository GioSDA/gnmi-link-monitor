# gNMI Link Monitor
A gNMI telemetry monitor written in Go - Detects & tracks link failures via Kafka and exposes Prometheus metrics for alerting.

## Prerequisites
- Linux, or WSL2 with systemd
- Docker Engine installed natively
- Containerlab
- Go 1.25+
- Make

## Quickstart
- `git clone https://github.com/GioSDA/gnmi-link-monitor`
- `cp .env.example .env` and set GNMI_USER and GNMI_PASS
- `make lab-up`
