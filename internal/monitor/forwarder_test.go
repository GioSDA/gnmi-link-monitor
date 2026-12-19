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
	if !ok || alertUp.Status != "resolved" || alertUp.Severity != "resolved" {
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
