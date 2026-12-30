// Package config loads and validates runtime configuration from environment variables.
package config

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	defaultMetricsAddr     = ":2112"
	defaultSampleInterval  = 10 * time.Second
	defaultTopicInterfaces = "telemetry.interfaces"
	defaultTopicBGP        = "telemetry.bgp"
	defaultTopicLinkEvents = "events.link"
	defaultTopicAlerts     = "alerts"
)

// LookupFunc matches os.LookupEnv for dependency-free testing.
type LookupFunc func(key string) (string, bool)

// Topics holds Kafka topic names used by the collector.
type Topics struct {
	Interfaces string
	BGP        string
	LinkEvents string
	Alerts     string
}

// Config holds all validated runtime settings for the collector.
type Config struct {
	GNMITargets        []string
	GNMIUser           string
	GNMIPass           string
	GNMIInsecure       bool
	GNMITLSSkipVerify  bool
	GNMICAFile         string
	GNMISampleInterval time.Duration

	KafkaBrokers []string
	KafkaTopics  Topics

	MetricsAddr string
	LogLevel    slog.Level
}

// LogValue implements slog.LogValuer and redacts sensitive fields.
func (c Config) LogValue() slog.Value {
	return slog.GroupValue(
		slog.Any("gnmi_targets", c.GNMITargets),
		slog.String("gnmi_user", c.GNMIUser),
		slog.String("gnmi_pass", "[REDACTED]"),
		slog.Bool("gnmi_insecure", c.GNMIInsecure),
		slog.Bool("gnmi_tls_skip_verify", c.GNMITLSSkipVerify),
		slog.String("gnmi_ca_file", c.GNMICAFile),
		slog.Duration("gnmi_sample_interval", c.GNMISampleInterval),
		slog.Any("kafka_brokers", c.KafkaBrokers),
		slog.Group("kafka_topics",
			slog.String("interfaces", c.KafkaTopics.Interfaces),
			slog.String("bgp", c.KafkaTopics.BGP),
			slog.String("link_events", c.KafkaTopics.LinkEvents),
			slog.String("alerts", c.KafkaTopics.Alerts),
		),
		slog.String("metrics_addr", c.MetricsAddr),
		slog.String("log_level", c.LogLevel.String()),
	)
}

// Load reads and validates configuration from process environment variables.
func Load() (Config, error) {
	return LoadFrom(os.LookupEnv)
}

// LoadFrom reads and validates configuration using the supplied lookup function.
func LoadFrom(lookup LookupFunc) (Config, error) {
	if lookup == nil {
		return Config{}, errors.New("lookup function must not be nil")
	}

	var errs []error

	rawPass, _ := lookup("GNMI_PASS")

	cfg := Config{
		GNMITargets:        splitCSV(getString(lookup, "GNMI_TARGETS", "")),
		GNMIUser:           getString(lookup, "GNMI_USER", ""),
		GNMIPass:           rawPass,
		GNMICAFile:         getString(lookup, "GNMI_CA_FILE", ""),
		GNMISampleInterval: defaultSampleInterval,
		KafkaBrokers:       splitCSV(getString(lookup, "KAFKA_BROKERS", "")),
		KafkaTopics: Topics{
			Interfaces: getString(lookup, "KAFKA_TOPIC_INTERFACES", defaultTopicInterfaces),
			BGP:        getString(lookup, "KAFKA_TOPIC_BGP", defaultTopicBGP),
			LinkEvents: getString(lookup, "KAFKA_TOPIC_LINK_EVENTS", defaultTopicLinkEvents),
			Alerts:     getString(lookup, "KAFKA_TOPIC_ALERTS", defaultTopicAlerts),
		},
		MetricsAddr: getString(lookup, "METRICS_ADDR", defaultMetricsAddr),
		LogLevel:    slog.LevelInfo,
	}

	if v, ok, err := getBool(lookup, "GNMI_INSECURE"); err != nil {
		errs = append(errs, err)
	} else if ok {
		cfg.GNMIInsecure = v
	}

	if v, ok, err := getBool(lookup, "GNMI_TLS_SKIP_VERIFY"); err != nil {
		errs = append(errs, err)
	} else if ok {
		cfg.GNMITLSSkipVerify = v
	}

	if raw, ok := lookup("GNMI_SAMPLE_INTERVAL"); ok && strings.TrimSpace(raw) != "" {
		d, err := time.ParseDuration(strings.TrimSpace(raw))
		if err != nil {
			errs = append(errs, fmt.Errorf("invalid GNMI_SAMPLE_INTERVAL %q: %w", raw, err))
		} else {
			cfg.GNMISampleInterval = d
		}
	}

	if raw, ok := lookup("LOG_LEVEL"); ok && strings.TrimSpace(raw) != "" {
		lvl, err := parseLogLevel(raw)
		if err != nil {
			errs = append(errs, err)
		} else {
			cfg.LogLevel = lvl
		}
	}

	if err := cfg.Validate(); err != nil {
		errs = append(errs, err)
	}

	if len(errs) > 0 {
		return Config{}, errors.Join(errs...)
	}

	return cfg, nil
}

// Validate checks that all required fields and combinations are valid.
func (c Config) Validate() error {
	var errs []error

	if len(c.GNMITargets) == 0 {
		errs = append(errs, errors.New("GNMI_TARGETS is required"))
	} else {
		for _, target := range c.GNMITargets {
			if err := validateHostPort(target, false); err != nil {
				errs = append(errs, fmt.Errorf("invalid GNMI_TARGETS entry %q: %w", target, err))
			}
		}
	}

	if strings.TrimSpace(c.GNMIUser) == "" {
		errs = append(errs, errors.New("GNMI_USER is required"))
	}
	if strings.TrimSpace(c.GNMIPass) == "" {
		errs = append(errs, errors.New("GNMI_PASS is required"))
	}

	if c.GNMIInsecure && (c.GNMITLSSkipVerify || c.GNMICAFile != "") {
		errs = append(errs, errors.New("GNMI_INSECURE cannot be combined with GNMI_TLS_SKIP_VERIFY or GNMI_CA_FILE"))
	}

	if c.GNMISampleInterval <= 0 {
		errs = append(errs, errors.New("GNMI_SAMPLE_INTERVAL must be greater than 0"))
	}

	if len(c.KafkaBrokers) == 0 {
		errs = append(errs, errors.New("KAFKA_BROKERS is required"))
	} else {
		for _, broker := range c.KafkaBrokers {
			if err := validateHostPort(broker, false); err != nil {
				errs = append(errs, fmt.Errorf("invalid KAFKA_BROKERS entry %q: %w", broker, err))
			}
		}
	}

	for name, val := range map[string]string{
		"KAFKA_TOPIC_INTERFACES":  c.KafkaTopics.Interfaces,
		"KAFKA_TOPIC_BGP":         c.KafkaTopics.BGP,
		"KAFKA_TOPIC_LINK_EVENTS": c.KafkaTopics.LinkEvents,
		"KAFKA_TOPIC_ALERTS":      c.KafkaTopics.Alerts,
	} {
		if strings.TrimSpace(val) == "" {
			errs = append(errs, fmt.Errorf("%s must not be empty", name))
		}
	}

	if err := validateHostPort(c.MetricsAddr, true); err != nil {
		errs = append(errs, fmt.Errorf("invalid METRICS_ADDR %q: %w", c.MetricsAddr, err))
	}

	return errors.Join(errs...)
}

func getString(lookup LookupFunc, key, fallback string) string {
	v, ok := lookup(key)
	if !ok {
		return fallback
	}
	trimmed := strings.TrimSpace(v)
	if trimmed == "" {
		return fallback
	}
	return trimmed
}

func getBool(lookup LookupFunc, key string) (bool, bool, error) {
	raw, ok := lookup(key)
	if !ok || strings.TrimSpace(raw) == "" {
		return false, false, nil
	}
	parsed, err := strconv.ParseBool(strings.TrimSpace(raw))
	if err != nil {
		return false, true, fmt.Errorf("invalid %s %q: %w", key, raw, err)
	}
	return parsed, true, nil
}

func splitCSV(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if trimmed := strings.TrimSpace(p); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}

func validateHostPort(addr string, allowEmptyHost bool) error {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return err
	}
	if !allowEmptyHost && strings.TrimSpace(host) == "" {
		return errors.New("host must not be empty")
	}
	p, err := strconv.Atoi(port)
	if err != nil || p < 1 || p > 65535 {
		return fmt.Errorf("port %q must be between 1 and 65535", port)
	}
	return nil
}

func parseLogLevel(raw string) (slog.Level, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "debug":
		return slog.LevelDebug, nil
	case "info":
		return slog.LevelInfo, nil
	case "warn", "warning":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	default:
		return 0, fmt.Errorf("invalid LOG_LEVEL %q (expected debug, info, warn, or error)", raw)
	}
}
