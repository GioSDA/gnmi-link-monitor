package config

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"
	"time"
)

func mapLookup(env map[string]string) LookupFunc {
	return func(key string) (string, bool) {
		v, ok := env[key]
		return v, ok
	}
}

func baseEnv() map[string]string {
	return map[string]string{
		"GNMI_TARGETS":  "172.20.20.11:57400, 172.20.20.12:57400, 172.20.20.13:57400",
		"GNMI_USER":     "admin",
		"GNMI_PASS":     "NokiaSrl1!",
		"KAFKA_BROKERS": "kafka:9092",
	}
}

func TestLoadFrom_Defaults(t *testing.T) {
	cfg, err := LoadFrom(mapLookup(baseEnv()))
	if err != nil {
		t.Fatalf("LoadFrom() unexpected error: %v", err)
	}

	wantTargets := []string{
		"172.20.20.11:57400",
		"172.20.20.12:57400",
		"172.20.20.13:57400",
	}
	if len(cfg.GNMITargets) != len(wantTargets) {
		t.Fatalf("GNMITargets len = %d, want %d", len(cfg.GNMITargets), len(wantTargets))
	}
	for i, want := range wantTargets {
		if cfg.GNMITargets[i] != want {
			t.Errorf("GNMITargets[%d] = %q, want %q", i, cfg.GNMITargets[i], want)
		}
	}

	if cfg.MetricsAddr != ":2112" {
		t.Errorf("MetricsAddr = %q, want %q", cfg.MetricsAddr, ":2112")
	}
	if cfg.GNMISampleInterval != 10*time.Second {
		t.Errorf("GNMISampleInterval = %v, want 10s", cfg.GNMISampleInterval)
	}
	if cfg.LogLevel != slog.LevelInfo {
		t.Errorf("LogLevel = %v, want INFO", cfg.LogLevel)
	}
	if cfg.KafkaTopics.Interfaces != "telemetry.interfaces" ||
		cfg.KafkaTopics.BGP != "telemetry.bgp" ||
		cfg.KafkaTopics.LinkEvents != "events.link" ||
		cfg.KafkaTopics.Alerts != "alerts" {
		t.Errorf("unexpected default topics: %+v", cfg.KafkaTopics)
	}
}

func TestLoadFrom_Overrides(t *testing.T) {
	env := baseEnv()
	env["GNMI_TLS_SKIP_VERIFY"] = "true"
	env["GNMI_CA_FILE"] = "/etc/ssl/certs/clab-ca.pem"
	env["GNMI_SAMPLE_INTERVAL"] = "5s"
	env["KAFKA_BROKERS"] = "kafka-1:9092,kafka-2:9092"
	env["KAFKA_TOPIC_ALERTS"] = "custom.alerts"
	env["METRICS_ADDR"] = "127.0.0.1:9100"
	env["LOG_LEVEL"] = "debug"

	cfg, err := LoadFrom(mapLookup(env))
	if err != nil {
		t.Fatalf("LoadFrom() unexpected error: %v", err)
	}

	if !cfg.GNMITLSSkipVerify {
		t.Error("expected GNMITLSSkipVerify to be true")
	}
	if cfg.GNMICAFile != "/etc/ssl/certs/clab-ca.pem" {
		t.Errorf("GNMICAFile = %q", cfg.GNMICAFile)
	}
	if cfg.GNMISampleInterval != 5*time.Second {
		t.Errorf("GNMISampleInterval = %v, want 5s", cfg.GNMISampleInterval)
	}
	if len(cfg.KafkaBrokers) != 2 {
		t.Errorf("KafkaBrokers = %v, want 2 entries", cfg.KafkaBrokers)
	}
	if cfg.KafkaTopics.Alerts != "custom.alerts" {
		t.Errorf("KafkaTopics.Alerts = %q, want custom.alerts", cfg.KafkaTopics.Alerts)
	}
	if cfg.MetricsAddr != "127.0.0.1:9100" {
		t.Errorf("MetricsAddr = %q, want 127.0.0.1:9100", cfg.MetricsAddr)
	}
	if cfg.LogLevel != slog.LevelDebug {
		t.Errorf("LogLevel = %v, want DEBUG", cfg.LogLevel)
	}
}

func TestLoadFrom_Errors(t *testing.T) {
	tests := []struct {
		name    string
		mutate  func(map[string]string)
		wantErr string
	}{
		{
			name:    "missing GNMI_TARGETS",
			mutate:  func(m map[string]string) { delete(m, "GNMI_TARGETS") },
			wantErr: "GNMI_TARGETS is required",
		},
		{
			name:    "invalid GNMI_TARGETS missing port",
			mutate:  func(m map[string]string) { m["GNMI_TARGETS"] = "172.20.20.11" },
			wantErr: "invalid GNMI_TARGETS entry",
		},
		{
			name:    "missing GNMI_USER",
			mutate:  func(m map[string]string) { m["GNMI_USER"] = "   " },
			wantErr: "GNMI_USER is required",
		},
		{
			name:    "missing GNMI_PASS",
			mutate:  func(m map[string]string) { delete(m, "GNMI_PASS") },
			wantErr: "GNMI_PASS is required",
		},
		{
			name:    "whitespace-only GNMI_PASS",
			mutate:  func(m map[string]string) { m["GNMI_PASS"] = "   " },
			wantErr: "GNMI_PASS is required",
		},
		{
			name:    "missing KAFKA_BROKERS",
			mutate:  func(m map[string]string) { delete(m, "KAFKA_BROKERS") },
			wantErr: "KAFKA_BROKERS is required",
		},
		{
			name:    "invalid KAFKA_BROKERS port",
			mutate:  func(m map[string]string) { m["KAFKA_BROKERS"] = "kafka:99999" },
			wantErr: "port \"99999\" must be between 1 and 65535",
		},
		{
			name: "conflicting insecure and tls skip verify",
			mutate: func(m map[string]string) {
				m["GNMI_INSECURE"] = "true"
				m["GNMI_TLS_SKIP_VERIFY"] = "true"
			},
			wantErr: "GNMI_INSECURE cannot be combined",
		},
		{
			name: "conflicting insecure and ca file",
			mutate: func(m map[string]string) {
				m["GNMI_INSECURE"] = "true"
				m["GNMI_CA_FILE"] = "/tmp/ca.pem"
			},
			wantErr: "GNMI_INSECURE cannot be combined",
		},
		{
			name:    "invalid GNMI_INSECURE bool",
			mutate:  func(m map[string]string) { m["GNMI_INSECURE"] = "nope" },
			wantErr: "invalid GNMI_INSECURE",
		},
		{
			name:    "invalid GNMI_SAMPLE_INTERVAL",
			mutate:  func(m map[string]string) { m["GNMI_SAMPLE_INTERVAL"] = "0s" },
			wantErr: "GNMI_SAMPLE_INTERVAL must be greater than 0",
		},
		{
			name:    "invalid METRICS_ADDR",
			mutate:  func(m map[string]string) { m["METRICS_ADDR"] = "2112" },
			wantErr: "invalid METRICS_ADDR",
		},
		{
			name:    "invalid LOG_LEVEL",
			mutate:  func(m map[string]string) { m["LOG_LEVEL"] = "verbose" },
			wantErr: "invalid LOG_LEVEL",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			env := baseEnv()
			tc.mutate(env)

			_, err := LoadFrom(mapLookup(env))
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("error = %q, want substring %q", err.Error(), tc.wantErr)
			}
		})
	}
}

func TestConfig_LogValueRedactsPassword(t *testing.T) {
	cfg, err := LoadFrom(mapLookup(baseEnv()))
	if err != nil {
		t.Fatalf("LoadFrom() unexpected error: %v", err)
	}

	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, nil))
	logger.Info("loaded config", slog.Any("config", cfg))

	out := buf.String()
	if strings.Contains(out, "NokiaSrl1!") {
		t.Fatalf("logged output leaked GNMIPass: %s", out)
	}
	if !strings.Contains(out, "[REDACTED]") {
		t.Fatalf("logged output missing [REDACTED]: %s", out)
	}
}
