package metrics

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestMetrics_PrometheusOutput(t *testing.T) {
	m := New()
	m.SetTargetUp("172.20.20.11:57400", true)
	m.SetTargetUp("172.20.20.12:57400", false)
	m.SetInterfaceOperStatus("172.20.20.11:57400", "ethernet-1/1", false)
	m.IncLinkTransition("172.20.20.11:57400", "ethernet-1/1", "down")
	m.IncGNMIUpdate("172.20.20.11:57400")
	m.IncGNMIReconnect("172.20.20.12:57400")
	m.IncKafkaPublished("events.link")
	m.IncKafkaError("alerts")

	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("GET /metrics status = %d, want 200", rec.Code)
	}

	body := rec.Body.String()
	wantLines := []string{
		`gnmi_target_up{target="172.20.20.11:57400"} 1`,
		`gnmi_target_up{target="172.20.20.12:57400"} 0`,
		`gnmi_interface_oper_status{interface="ethernet-1/1",target="172.20.20.11:57400"} 0`,
		`gnmi_link_transitions_total{interface="ethernet-1/1",state="down",target="172.20.20.11:57400"} 1`,
		`gnmi_updates_total{target="172.20.20.11:57400"} 1`,
		`gnmi_reconnects_total{target="172.20.20.12:57400"} 1`,
		`kafka_messages_published_total{topic="events.link"} 1`,
		`kafka_publish_errors_total{topic="alerts"} 1`,
	}

	for _, want := range wantLines {
		if !strings.Contains(body, want) {
			t.Errorf("metrics output missing %q\nbody:\n%s", want, body)
		}
	}
}

func TestMetrics_HealthAndReadiness(t *testing.T) {
	m := New()
	h := m.Handler()

	// /healthz is always 200.
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /healthz status = %d, want 200", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), `"ok"`) {
		t.Errorf("GET /healthz body = %q, want ok", rec.Body.String())
	}

	// /readyz starts 503 until SetReady(true).
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("initial GET /readyz status = %d, want 503", rec.Code)
	}

	m.SetReady(true)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("ready GET /readyz status = %d, want 200", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), `"ready"`) {
		t.Errorf("ready GET /readyz body = %q, want ready", rec.Body.String())
	}

	// Optional readyCheck gates /readyz even when SetReady(true).
	depReady := false
	m.SetReadyCheck(func() bool { return depReady })
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("GET /readyz with failing check status = %d, want 503", rec.Code)
	}

	depReady = true
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /readyz with passing check status = %d, want 200", rec.Code)
	}

	// SetReady(false) overrides a passing readyCheck.
	m.SetReady(false)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("GET /readyz after SetReady(false) status = %d, want 503", rec.Code)
	}

	// Clearing readyCheck restores lifecycle-only readiness.
	m.SetReadyCheck(nil)
	m.SetReady(true)
	if !m.Ready() {
		t.Fatal("expected Ready() == true after clearing readyCheck")
	}
}

func TestMetrics_SyncedTargets(t *testing.T) {
	m := New()
	if got := m.SyncedTargets(); got != 0 {
		t.Fatalf("initial SyncedTargets() = %d, want 0", got)
	}

	m.SetTargetUp("172.20.20.11:57400", true)
	m.SetTargetUp("172.20.20.11:57400", true) // duplicate update stays 1
	m.SetTargetUp("172.20.20.12:57400", true)
	if got := m.SyncedTargets(); got != 2 {
		t.Fatalf("SyncedTargets() = %d, want 2", got)
	}

	m.SetTargetUp("172.20.20.11:57400", false)
	if got := m.SyncedTargets(); got != 1 {
		t.Fatalf("SyncedTargets() after drop = %d, want 1", got)
	}

	m.SetTargetUp("172.20.20.12:57400", false)
	if got := m.SyncedTargets(); got != 0 {
		t.Fatalf("SyncedTargets() after all down = %d, want 0", got)
	}
}

func TestServe_GracefulShutdown(t *testing.T) {
	m := New()
	m.SetReady(true)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- Serve(ctx, "127.0.0.1:0", m, logger)
	}()

	// Cancel shortly after startup and verify clean shutdown without error.
	time.Sleep(25 * time.Millisecond)
	cancel()

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("Serve() returned unexpected error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Serve() did not shut down within timeout")
	}

	if m.Ready() {
		t.Error("expected Ready() == false after Serve shutdown")
	}
}

func TestNewServer_Timeouts(t *testing.T) {
	srv := NewServer(":2112", New())
	if srv.ReadHeaderTimeout != defaultReadHeaderTimeout {
		t.Errorf("ReadHeaderTimeout = %v, want %v", srv.ReadHeaderTimeout, defaultReadHeaderTimeout)
	}
	if srv.WriteTimeout != defaultWriteTimeout {
		t.Errorf("WriteTimeout = %v, want %v", srv.WriteTimeout, defaultWriteTimeout)
	}
	if srv.IdleTimeout != defaultIdleTimeout {
		t.Errorf("IdleTimeout = %v, want %v", srv.IdleTimeout, defaultIdleTimeout)
	}
}

func TestMetrics_Init(t *testing.T) {
	m := New()
	m.SetTargetUp("172.20.20.11:57400", false)
	m.IncKafkaPublished("events.link")

	m.Init(
		[]string{"172.20.20.11:57400", "172.20.20.12:57400", ""},
		[]string{"events.link", "alerts", ""},
	)

	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /metrics status = %d, want 200", rec.Code)
	}

	body := rec.Body.String()
	wantLines := []string{
		`gnmi_target_up{target="172.20.20.11:57400"} 0`,
		`gnmi_target_up{target="172.20.20.12:57400"} 0`,
		`kafka_messages_published_total{topic="events.link"} 1`, // existing count preserved
		`kafka_messages_published_total{topic="alerts"} 0`,
		`kafka_publish_errors_total{topic="events.link"} 0`,
		`kafka_publish_errors_total{topic="alerts"} 0`,
	}
	for _, want := range wantLines {
		if !strings.Contains(body, want) {
			t.Errorf("metrics output missing %q\nbody:\n%s", want, body)
		}
	}
	if m.SyncedTargets() != 0 {
		t.Errorf("SyncedTargets() = %d, want 0", m.SyncedTargets())
	}
}
