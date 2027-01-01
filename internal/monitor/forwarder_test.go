package monitor

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/GioSDA/gnmi-link-monitor/internal/config"
	"github.com/GioSDA/gnmi-link-monitor/internal/gnmi"
	"github.com/GioSDA/gnmi-link-monitor/internal/metrics"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

type publishedRecord struct {
	topic   string
	key     string
	payload any
}

type stubPublisher struct {
	records []publishedRecord
	errBy   map[string]error
}

func (s *stubPublisher) PublishJSON(_ context.Context, topic, key string, payload any) error {
	s.records = append(s.records, publishedRecord{
		topic:   topic,
		key:     key,
		payload: payload,
	})
	if s.errBy != nil {
		if err, ok := s.errBy[topic]; ok {
			return err
		}
	}
	return nil
}

func defaultTopics() config.Topics {
	return config.Topics{
		Interfaces: "telemetry.interfaces",
		BGP:        "telemetry.bgp",
		LinkEvents: "events.link",
		Alerts:     "alerts",
	}
}

func TestForwarder_LinkTransitionsAndRecovery(t *testing.T) {
	pub := &stubPublisher{}
	m := metrics.New()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	f, err := NewForwarder(pub, defaultTopics(), m, logger)
	if err != nil {
		t.Fatalf("NewForwarder() error: %v", err)
	}

	target := "172.20.20.11:57400"
	iface := "ethernet-1/1"
	ts := time.Date(2026, 12, 16, 22, 0, 0, 0, time.UTC)

	// 1. Initial admin-state and oper-state baseline (no transition emitted).
	if err := f.Handle(context.Background(), gnmi.UpdateEvent{
		Target:    target,
		Timestamp: ts,
		Path:      "/interface[name=ethernet-1/1]/admin-state",
		Keys:      map[string]string{"name": iface},
		Value:     "enable",
		Synced:    false,
	}); err != nil {
		t.Fatalf("Handle(admin-state) error: %v", err)
	}

	if err := f.Handle(context.Background(), gnmi.UpdateEvent{
		Target:    target,
		Timestamp: ts,
		Path:      "/interface[name=ethernet-1/1]/oper-state",
		Keys:      map[string]string{"name": iface},
		Value:     "up",
		Synced:    false,
	}); err != nil {
		t.Fatalf("Handle(initial oper-state) error: %v", err)
	}

	if len(pub.records) != 2 {
		t.Fatalf("baseline published records = %d, want 2 (telemetry.interfaces only)", len(pub.records))
	}
	if got := testutil.ToFloat64(m.InterfaceOperStatus.WithLabelValues(target, iface)); got != 1 {
		t.Errorf("gnmi_interface_oper_status = %v, want 1", got)
	}

	// 2. Live up -> down transition emits telemetry.interfaces + events.link + firing critical alert.
	if err := f.Handle(context.Background(), gnmi.UpdateEvent{
		Target:    target,
		Timestamp: ts.Add(5 * time.Second),
		Path:      "/interface[name=ethernet-1/1]/oper-state",
		Keys:      map[string]string{"name": iface},
		Value:     "down",
		Synced:    true,
	}); err != nil {
		t.Fatalf("Handle(down) error: %v", err)
	}

	if len(pub.records) != 5 {
		t.Fatalf("published records after down = %d, want 5", len(pub.records))
	}
	linkEv, ok := pub.records[3].payload.(LinkEvent)
	if !ok || pub.records[3].topic != "events.link" {
		t.Fatalf("record[3] = %+v, want LinkEvent on events.link", pub.records[3])
	}
	if linkEv.PreviousState != "up" || linkEv.CurrentState != "down" || linkEv.AdminState != "enable" {
		t.Errorf("unexpected LinkEvent: %+v", linkEv)
	}

	alertDown, ok := pub.records[4].payload.(Alert)
	if !ok || pub.records[4].topic != "alerts" {
		t.Fatalf("record[4] = %+v, want Alert on alerts", pub.records[4])
	}
	if alertDown.Status != "firing" || alertDown.Severity != "critical" {
		t.Errorf("unexpected down Alert: %+v", alertDown)
	}
	if got := testutil.ToFloat64(m.InterfaceOperStatus.WithLabelValues(target, iface)); got != 0 {
		t.Errorf("gnmi_interface_oper_status = %v, want 0", got)
	}
	if got := testutil.ToFloat64(m.LinkTransitions.WithLabelValues(target, iface, "down")); got != 1 {
		t.Errorf("gnmi_link_transitions_total(down) = %v, want 1", got)
	}

	// 3. Redundant down -> down does not emit duplicate transition or alert.
	if err := f.Handle(context.Background(), gnmi.UpdateEvent{
		Target:    target,
		Timestamp: ts.Add(10 * time.Second),
		Path:      "/interface[name=ethernet-1/1]/oper-state",
		Keys:      map[string]string{"name": iface},
		Value:     "down",
		Synced:    false,
	}); err != nil {
		t.Fatalf("Handle(redundant down) error: %v", err)
	}
	if len(pub.records) != 6 {
		t.Fatalf("published records after redundant down = %d, want 6", len(pub.records))
	}

	// 4. Recovery down -> up emits events.link + resolved alert.
	if err := f.Handle(context.Background(), gnmi.UpdateEvent{
		Target:    target,
		Timestamp: ts.Add(15 * time.Second),
		Path:      "/interface[name=ethernet-1/1]/oper-state",
		Keys:      map[string]string{"name": iface},
		Value:     "up",
		Synced:    true,
	}); err != nil {
		t.Fatalf("Handle(up) error: %v", err)
	}

	if len(pub.records) != 9 {
		t.Fatalf("published records after recovery = %d, want 9", len(pub.records))
	}
	alertUp, ok := pub.records[8].payload.(Alert)
	if !ok || alertUp.Status != "resolved" || alertUp.Severity != "info" {
		t.Errorf("unexpected recovery Alert: %+v", pub.records[8])
	}
	if got := testutil.ToFloat64(m.InterfaceOperStatus.WithLabelValues(target, iface)); got != 1 {
		t.Errorf("gnmi_interface_oper_status = %v, want 1", got)
	}
	if got := testutil.ToFloat64(m.LinkTransitions.WithLabelValues(target, iface, "up")); got != 1 {
		t.Errorf("gnmi_link_transitions_total(up) = %v, want 1", got)
	}
}

func TestForwarder_AdminDisabledSeverityAndDeletes(t *testing.T) {
	pub := &stubPublisher{}
	f, err := NewForwarder(pub, defaultTopics(), nil, nil)
	if err != nil {
		t.Fatalf("NewForwarder() error: %v", err)
	}

	target := "172.20.20.12:57400"
	iface := "ethernet-1/2"

	_ = f.Handle(context.Background(), gnmi.UpdateEvent{
		Target: target,
		Path:   "/interface[name=ethernet-1/2]/admin-state",
		Keys:   map[string]string{"name": iface},
		Value:  "disable",
	})
	_ = f.Handle(context.Background(), gnmi.UpdateEvent{
		Target: target,
		Path:   "/interface[name=ethernet-1/2]/oper-state",
		Keys:   map[string]string{"name": iface},
		Value:  "srl_nokia-interfaces:up",
	})
	_ = f.Handle(context.Background(), gnmi.UpdateEvent{
		Target: target,
		Path:   "/interface[name=ethernet-1/2]/oper-state",
		Keys:   map[string]string{"name": iface},
		Value:  "down",
	})

	last := pub.records[len(pub.records)-1]
	alert, ok := last.payload.(Alert)
	if !ok {
		t.Fatalf("expected Alert, got %T", last.payload)
	}
	if alert.Severity != "warning" || alert.Status != "firing" {
		t.Errorf("admin-disabled alert = %+v, want severity=warning status=firing", alert)
	}

	// Delete notification forwards raw event without panicking.
	if err := f.Handle(context.Background(), gnmi.UpdateEvent{
		Target: target,
		Path:   "/interface[name=ethernet-1/2]",
		Keys:   map[string]string{"name": iface},
		Delete: true,
	}); err != nil {
		t.Fatalf("Handle(delete) error: %v", err)
	}
}

func TestForwarder_RunResilienceAndValidation(t *testing.T) {
	if _, err := NewForwarder(nil, defaultTopics(), nil, nil); err == nil {
		t.Fatal("expected error for nil publisher")
	}

	pub := &stubPublisher{
		errBy: map[string]error{"telemetry.interfaces": errors.New("broker timeout")},
	}
	f, err := NewForwarder(pub, defaultTopics(), nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("NewForwarder() error: %v", err)
	}

	if err := f.Run(context.Background(), nil); err == nil {
		t.Fatal("expected error for nil updates channel")
	}

	ch := make(chan gnmi.UpdateEvent, 2)
	ch <- gnmi.UpdateEvent{
		Target: "172.20.20.11:57400",
		Path:   "/interface[name=ethernet-1/1]/oper-state",
		Keys:   map[string]string{"name": "ethernet-1/1"},
		Value:  "up",
	}
	close(ch)

	if err := f.Run(context.Background(), ch); err != nil {
		t.Fatalf("Run() unexpected error: %v", err)
	}
	if len(pub.records) != 1 {
		t.Errorf("records = %d, want 1", len(pub.records))
	}
}

func TestForwarder_ModulePrefixedPathsAndBracketSafety(t *testing.T) {
	pub := &stubPublisher{}
	m := metrics.New()
	f, err := NewForwarder(pub, defaultTopics(), m, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("NewForwarder() error: %v", err)
	}

	target := "172.20.20.13:57400"
	iface := "ethernet-1/11"

	// Module-prefixed leaf paths must be recognized for admin-state and oper-state tracking.
	if err := f.Handle(context.Background(), gnmi.UpdateEvent{
		Target: target,
		Path:   "/srl_nokia-interfaces:interface[name=ethernet-1/11]/srl_nokia-interfaces:admin-state",
		Keys:   map[string]string{"name": iface},
		Value:  "disable",
	}); err != nil {
		t.Fatalf("Handle(admin-state) error: %v", err)
	}
	if err := f.Handle(context.Background(), gnmi.UpdateEvent{
		Target: target,
		Path:   "/srl_nokia-interfaces:interface[name=ethernet-1/11]/srl_nokia-interfaces:oper-state",
		Keys:   map[string]string{"name": iface},
		Value:  "up",
	}); err != nil {
		t.Fatalf("Handle(up) error: %v", err)
	}
	if err := f.Handle(context.Background(), gnmi.UpdateEvent{
		Target: target,
		Path:   "/srl_nokia-interfaces:interface[name=ethernet-1/11]/srl_nokia-interfaces:oper-state",
		Keys:   map[string]string{"name": iface},
		Value:  "down",
	}); err != nil {
		t.Fatalf("Handle(down) error: %v", err)
	}

	if got := testutil.ToFloat64(m.InterfaceOperStatus.WithLabelValues(target, iface)); got != 0 {
		t.Errorf("gnmi_interface_oper_status = %v, want 0", got)
	}
	if got := testutil.ToFloat64(m.LinkTransitions.WithLabelValues(target, iface, "down")); got != 1 {
		t.Errorf("gnmi_link_transitions_total(down) = %v, want 1", got)
	}

	alert, ok := pub.records[len(pub.records)-1].payload.(Alert)
	if !ok || alert.Status != "firing" || alert.Severity != "warning" {
		t.Errorf("expected warning firing alert, got %+v", pub.records[len(pub.records)-1])
	}

	// Ensure slashes inside [...] key selectors never match as a leaf name.
	if isOperStatePath("/interface[name=foo/oper-state]") {
		t.Error("expected key selector containing /oper-state not to match oper-state leaf")
	}
	if isAdminStatePath("/interface[name=foo/admin-state]") {
		t.Error("expected key selector containing /admin-state not to match admin-state leaf")
	}
}

func TestForwarder_TransitionDelayHandlesOutOfOrderAdminDisable(t *testing.T) {
	pub := &stubPublisher{}
	m := metrics.New()
	f, err := NewForwarder(
		pub,
		defaultTopics(),
		m,
		slog.New(slog.NewTextHandler(io.Discard, nil)),
		WithTransitionDelay(50*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("NewForwarder() error: %v", err)
	}

	target := "172.20.20.11:57400"
	iface := "ethernet-1/1"
	ts := time.Date(2026, 12, 21, 23, 12, 50, 0, time.UTC)

	// Baseline: admin enable, oper up.
	_ = f.Handle(context.Background(), gnmi.UpdateEvent{
		Target: target, Timestamp: ts, Path: "/srl_nokia-interfaces:interface[name=ethernet-1/1]/admin-state",
		Keys: map[string]string{"name": iface}, Value: "enable",
	})
	_ = f.Handle(context.Background(), gnmi.UpdateEvent{
		Target: target, Timestamp: ts, Path: "/srl_nokia-interfaces:interface[name=ethernet-1/1]/oper-state",
		Keys: map[string]string{"name": iface}, Value: "up",
	})

	// oper-state "down" arrives BEFORE admin-state "disable".
	if err := f.Handle(context.Background(), gnmi.UpdateEvent{
		Target: target, Timestamp: ts.Add(1 * time.Second),
		Path: "/srl_nokia-interfaces:interface[name=ethernet-1/1]/oper-state",
		Keys: map[string]string{"name": iface}, Value: "down", Synced: true,
	}); err != nil {
		t.Fatalf("Handle(down) error: %v", err)
	}

	// Raw metric updates immediately, while alert is deferred.
	if got := testutil.ToFloat64(m.InterfaceOperStatus.WithLabelValues(target, iface)); got != 0 {
		t.Errorf("gnmi_interface_oper_status = %v, want 0", got)
	}
	for _, r := range pub.records {
		if r.topic == "alerts" || r.topic == "events.link" {
			t.Fatalf("expected down transition to be deferred, got %+v", r)
		}
	}

	// Trailing admin-state "disable" arrives within the window -> flushes immediately as warning.
	if err := f.Handle(context.Background(), gnmi.UpdateEvent{
		Target: target, Timestamp: ts.Add(1005 * time.Millisecond),
		Path: "/srl_nokia-interfaces:interface[name=ethernet-1/1]/admin-state",
		Keys: map[string]string{"name": iface}, Value: "disable", Synced: true,
	}); err != nil {
		t.Fatalf("Handle(admin disable) error: %v", err)
	}

	var alerts []Alert
	for _, r := range pub.records {
		if r.topic == "alerts" {
			alerts = append(alerts, r.payload.(Alert))
		}
	}
	if len(alerts) != 1 {
		t.Fatalf("alerts len = %d, want 1", len(alerts))
	}
	if alerts[0].Severity != "warning" || alerts[0].AdminState != "disable" || alerts[0].Status != "firing" {
		t.Errorf("unexpected alert: %+v", alerts[0])
	}
	if !alerts[0].Timestamp.Equal(ts.Add(1 * time.Second)) {
		t.Errorf("alert timestamp = %v, want original down event timestamp %v", alerts[0].Timestamp, ts.Add(1*time.Second))
	}
}

func TestForwarder_TransitionDelayFlushesCriticalViaRunTimer(t *testing.T) {
	pub := &stubPublisher{}
	m := metrics.New()
	f, err := NewForwarder(
		pub,
		defaultTopics(),
		m,
		slog.New(slog.NewTextHandler(io.Discard, nil)),
		WithTransitionDelay(30*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("NewForwarder() error: %v", err)
	}

	target := "172.20.20.12:57400"
	iface := "ethernet-1/1"
	ch := make(chan gnmi.UpdateEvent, 4)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan error, 1)
	go func() {
		done <- f.Run(ctx, ch)
	}()

	ch <- gnmi.UpdateEvent{
		Target: target, Path: "/interface[name=ethernet-1/1]/admin-state",
		Keys: map[string]string{"name": iface}, Value: "enable",
	}
	ch <- gnmi.UpdateEvent{
		Target: target, Path: "/interface[name=ethernet-1/1]/oper-state",
		Keys: map[string]string{"name": iface}, Value: "up",
	}
	ch <- gnmi.UpdateEvent{
		Target: target, Path: "/interface[name=ethernet-1/1]/oper-state",
		Keys: map[string]string{"name": iface}, Value: "down", Synced: true,
	}

	// Wait longer than transitionDelay so timer fires inside Run() (not EOF flush).
	time.Sleep(100 * time.Millisecond)
	close(ch)

	if err := <-done; err != nil {
		t.Fatalf("Run() error: %v", err)
	}

	var alerts []Alert
	for _, r := range pub.records {
		if r.topic == "alerts" {
			alerts = append(alerts, r.payload.(Alert))
		}
	}
	if len(alerts) != 1 {
		t.Fatalf("alerts len = %d, want 1", len(alerts))
	}
	if alerts[0].Severity != "critical" || alerts[0].AdminState != "enable" {
		t.Errorf("unexpected peer alert: %+v", alerts[0])
	}
	if got := testutil.ToFloat64(m.LinkTransitions.WithLabelValues(target, iface, "down")); got != 1 {
		t.Errorf("gnmi_link_transitions_total(down) = %v, want 1", got)
	}
}

func TestForwarder_FastRecoveryAndFlushOnClose(t *testing.T) {
	pub := &stubPublisher{}
	f, err := NewForwarder(
		pub,
		defaultTopics(),
		nil,
		slog.New(slog.NewTextHandler(io.Discard, nil)),
		WithTransitionDelay(200*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("NewForwarder() error: %v", err)
	}

	target := "172.20.20.11:57400"
	iface := "ethernet-1/2"

	// Fast down -> up within delay emits both down (critical) and recovery (resolved).
	_ = f.Handle(context.Background(), gnmi.UpdateEvent{
		Target: target, Path: "/interface[name=ethernet-1/2]/admin-state",
		Keys: map[string]string{"name": iface}, Value: "enable",
	})
	_ = f.Handle(context.Background(), gnmi.UpdateEvent{
		Target: target, Path: "/interface[name=ethernet-1/2]/oper-state",
		Keys: map[string]string{"name": iface}, Value: "up",
	})
	_ = f.Handle(context.Background(), gnmi.UpdateEvent{
		Target: target, Path: "/interface[name=ethernet-1/2]/oper-state",
		Keys: map[string]string{"name": iface}, Value: "down",
	})
	_ = f.Handle(context.Background(), gnmi.UpdateEvent{
		Target: target, Path: "/interface[name=ethernet-1/2]/oper-state",
		Keys: map[string]string{"name": iface}, Value: "up",
	})

	var alerts []Alert
	for _, r := range pub.records {
		if r.topic == "alerts" {
			alerts = append(alerts, r.payload.(Alert))
		}
	}
	if len(alerts) != 2 {
		t.Fatalf("alerts len = %d, want 2 (firing + resolved)", len(alerts))
	}
	if alerts[0].Status != "firing" || alerts[0].Severity != "critical" {
		t.Errorf("alerts[0] = %+v, want firing critical", alerts[0])
	}
	if alerts[1].Status != "resolved" || alerts[1].Severity != "info" {
		t.Errorf("alerts[1] = %+v, want status=resolved severity=info", alerts[1])
	}

	// Closing updates channel flushes any pending down transition before exit.
	ch := make(chan gnmi.UpdateEvent, 1)
	ch <- gnmi.UpdateEvent{
		Target: target, Path: "/interface[name=ethernet-1/2]/oper-state",
		Keys: map[string]string{"name": iface}, Value: "down",
	}
	close(ch)
	if err := f.Run(context.Background(), ch); err != nil {
		t.Fatalf("Run() error: %v", err)
	}
	alerts = nil
	for _, r := range pub.records {
		if r.topic == "alerts" {
			alerts = append(alerts, r.payload.(Alert))
		}
	}
	if len(alerts) != 3 || alerts[2].Status != "firing" {
		t.Fatalf("expected 3rd firing alert flushed on channel close, got %+v", alerts)
	}
}

func TestForwarder_PendingCoalesceDropsReturnToOriginalState(t *testing.T) {
	pub := &stubPublisher{}
	m := metrics.New()
	f, err := NewForwarder(
		pub,
		defaultTopics(),
		m,
		slog.New(slog.NewTextHandler(io.Discard, nil)),
		WithTransitionDelay(200*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("NewForwarder() error: %v", err)
	}

	target := "172.20.20.11:57400"
	iface := "ethernet-1/1"
	ts := time.Date(2026, 12, 28, 18, 0, 0, 0, time.UTC)

	// Baseline: admin enable, oper down.
	_ = f.Handle(context.Background(), gnmi.UpdateEvent{
		Target: target, Timestamp: ts, Path: "/interface[name=ethernet-1/1]/admin-state",
		Keys: map[string]string{"name": iface}, Value: "enable",
	})
	_ = f.Handle(context.Background(), gnmi.UpdateEvent{
		Target: target, Timestamp: ts, Path: "/interface[name=ethernet-1/1]/oper-state",
		Keys: map[string]string{"name": iface}, Value: "down",
	})

	// down -> lower-layer-down -> down within delay cancels pending instead of emitting down -> down.
	_ = f.Handle(context.Background(), gnmi.UpdateEvent{
		Target: target, Timestamp: ts.Add(1 * time.Second), Path: "/interface[name=ethernet-1/1]/oper-state",
		Keys: map[string]string{"name": iface}, Value: "lower-layer-down", Synced: true,
	})
	_ = f.Handle(context.Background(), gnmi.UpdateEvent{
		Target: target, Timestamp: ts.Add(1050 * time.Millisecond), Path: "/interface[name=ethernet-1/1]/oper-state",
		Keys: map[string]string{"name": iface}, Value: "down", Synced: true,
	})
	// Trailing admin disable and explicit Flush must not emit a phantom transition.
	_ = f.Handle(context.Background(), gnmi.UpdateEvent{
		Target: target, Timestamp: ts.Add(1100 * time.Millisecond), Path: "/interface[name=ethernet-1/1]/admin-state",
		Keys: map[string]string{"name": iface}, Value: "disable", Synced: true,
	})
	if err := f.Flush(context.Background()); err != nil {
		t.Fatalf("Flush() error: %v", err)
	}

	for _, r := range pub.records {
		if r.topic == "events.link" || r.topic == "alerts" {
			t.Fatalf("expected no transition or alert for down -> lower-layer-down -> down, got %+v", r)
		}
	}
	if got := testutil.ToFloat64(m.InterfaceOperStatus.WithLabelValues(target, iface)); got != 0 {
		t.Errorf("gnmi_interface_oper_status = %v, want 0", got)
	}
	if got := testutil.ToFloat64(m.LinkTransitions.WithLabelValues(target, iface, "down")); got != 0 {
		t.Errorf("gnmi_link_transitions_total(down) = %v, want 0", got)
	}

	// Ensure up -> lower-layer-down -> down still coalesces to a single up -> down transition.
	_ = f.Handle(context.Background(), gnmi.UpdateEvent{
		Target: target, Timestamp: ts.Add(2 * time.Second), Path: "/interface[name=ethernet-1/1]/admin-state",
		Keys: map[string]string{"name": iface}, Value: "enable", Synced: true,
	})
	_ = f.Handle(context.Background(), gnmi.UpdateEvent{
		Target: target, Timestamp: ts.Add(2 * time.Second), Path: "/interface[name=ethernet-1/1]/oper-state",
		Keys: map[string]string{"name": iface}, Value: "up", Synced: true,
	})
	pub.records = nil

	_ = f.Handle(context.Background(), gnmi.UpdateEvent{
		Target: target, Timestamp: ts.Add(3 * time.Second), Path: "/interface[name=ethernet-1/1]/oper-state",
		Keys: map[string]string{"name": iface}, Value: "lower-layer-down", Synced: true,
	})
	downTS := ts.Add(3050 * time.Millisecond)
	_ = f.Handle(context.Background(), gnmi.UpdateEvent{
		Target: target, Timestamp: downTS, Path: "/interface[name=ethernet-1/1]/oper-state",
		Keys: map[string]string{"name": iface}, Value: "down", Synced: true,
	})
	if err := f.Flush(context.Background()); err != nil {
		t.Fatalf("Flush() error: %v", err)
	}

	var linkEvents []LinkEvent
	var alerts []Alert
	for _, r := range pub.records {
		switch r.topic {
		case "events.link":
			linkEvents = append(linkEvents, r.payload.(LinkEvent))
		case "alerts":
			alerts = append(alerts, r.payload.(Alert))
		}
	}
	if len(linkEvents) != 1 || linkEvents[0].PreviousState != "up" || linkEvents[0].CurrentState != "down" || !linkEvents[0].Timestamp.Equal(downTS) {
		t.Fatalf("unexpected coalesced linkEvents: %+v", linkEvents)
	}
	if len(alerts) != 1 || alerts[0].Severity != "critical" || alerts[0].Status != "firing" {
		t.Fatalf("unexpected coalesced alerts: %+v", alerts)
	}
}
