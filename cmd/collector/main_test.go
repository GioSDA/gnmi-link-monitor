package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"
)

type stubPinger struct {
	err atomic.Pointer[error]
}

func (s *stubPinger) Ping(_ context.Context) error {
	if err := s.err.Load(); err != nil {
		return *err
	}
	return nil
}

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

func TestMonitorKafkaReadiness(t *testing.T) {
	pinger := &stubPinger{}
	downErr := errors.New("broker unavailable")
	pinger.err.Store(&downErr)

	var ready atomic.Bool
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan struct{})
	go func() {
		monitorKafkaReadiness(ctx, pinger, &ready, 10*time.Millisecond, 100*time.Millisecond, logger)
		close(done)
	}()

	waitForReady := func(want bool) {
		t.Helper()
		deadline := time.Now().Add(time.Second)
		for time.Now().Before(deadline) {
			if ready.Load() == want {
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
		t.Fatalf("kafkaReady = %v, want %v", ready.Load(), want)
	}

	// Recover from initial failure.
	pinger.err.Store(nil)
	waitForReady(true)

	// Drop again when broker becomes unreachable.
	pinger.err.Store(&downErr)
	waitForReady(false)

	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("monitorKafkaReadiness did not stop on context cancel")
	}
}
