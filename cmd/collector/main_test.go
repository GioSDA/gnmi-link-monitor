package main

import (
	"context"
	"io"
	"log/slog"
	"testing"
)

func TestRun_MissingConfig(t *testing.T) {
	t.Setenv("GNMI_TARGETS", "")
	t.Setenv("GNMI_USER", "")
	t.Setenv("GNMI_PASS", "")
	t.Setenv("KAFKA_BROKERS", "")

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	if err := run(context.Background(), nil, logger); err == nil {
		t.Fatal("expected run() to fail when required env vars are missing")
	}
}
