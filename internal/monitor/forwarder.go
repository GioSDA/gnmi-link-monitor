// Package monitor tracks interface state from gNMI updates and forwards telemetry and transition alerts.
package monitor

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/GioSDA/gnmi-link-monitor/internal/config"
	"github.com/GioSDA/gnmi-link-monitor/internal/gnmi"
	"github.com/GioSDA/gnmi-link-monitor/internal/metrics"
)

const defaultPublishTimeout = 5 * time.Second

// Publisher sends JSON-encoded records to Kafka topics.
type Publisher interface {
	PublishJSON(ctx context.Context, topic, key string, payload any) error
}

// LinkEvent records a change in an interface's operational state.
type LinkEvent struct {
	Target        string    `json:"target"`
	Interface     string    `json:"interface"`
	PreviousState string    `json:"previous_state"`
	CurrentState  string    `json:"current_state"`
	AdminState    string    `json:"admin_state,omitempty"`
	Timestamp     time.Time `json:"timestamp"`
}

// Alert represents a link-down or recovery alert derived from a LinkEvent.
type Alert struct {
	AlertName     string    `json:"alert_name"`
	Severity      string    `json:"severity"`
	Status        string    `json:"status"`
	Target        string    `json:"target"`
	Interface     string    `json:"interface"`
	PreviousState string    `json:"previous_state"`
	CurrentState  string    `json:"current_state"`
	AdminState    string    `json:"admin_state,omitempty"`
	Summary       string    `json:"summary"`
	Timestamp     time.Time `json:"timestamp"`
}

type linkKey struct {
	target string
	iface  string
}

type linkState struct {
	operState  string
	adminState string
}

// Forwarder tracks per-interface state and forwards gNMI updates, link transitions, and alerts.
type Forwarder struct {
	pub            Publisher
	topics         config.Topics
	metrics        *metrics.Metrics
	logger         *slog.Logger
	publishTimeout time.Duration
	states         map[linkKey]linkState
}

// NewForwarder constructs a Forwarder for processing gNMI UpdateEvents.
func NewForwarder(pub Publisher, topics config.Topics, m *metrics.Metrics, logger *slog.Logger) (*Forwarder, error) {
	if pub == nil {
		return nil, errors.New("publisher must not be nil")
	}
	if logger == nil {
		logger = slog.Default()
	}

	return &Forwarder{
		pub:            pub,
		topics:         topics,
		metrics:        m,
		logger:         logger,
		publishTimeout: defaultPublishTimeout,
		states:         make(map[linkKey]linkState),
	}, nil
}

// Run consumes gNMI UpdateEvents until updates is closed or ctx is cancelled.
func (f *Forwarder) Run(ctx context.Context, updates <-chan gnmi.UpdateEvent) error {
	if updates == nil {
		return errors.New("updates channel must not be nil")
	}

	for {
		select {
		case <-ctx.Done():
			return nil
		case ev, ok := <-updates:
			if !ok {
				return nil
			}
			pubCtx, cancel := context.WithTimeout(ctx, f.publishTimeout)
			err := f.Handle(pubCtx, ev)
			cancel()
			if err != nil && ctx.Err() == nil {
				f.logger.Error("failed to forward gNMI update",
					slog.String("target", ev.Target),
					slog.String("path", ev.Path),
					slog.Any("error", err),
				)
			}
		}
	}
}

// Handle forwards a single UpdateEvent to telemetry.interfaces and emits transition events/alerts.
func (f *Forwarder) Handle(ctx context.Context, ev gnmi.UpdateEvent) error {
	iface := ev.Keys["name"]
	key := partitionKey(ev.Target, iface)

	var errs []error
	if err := f.pub.PublishJSON(ctx, f.topics.Interfaces, key, ev); err != nil {
		errs = append(errs, err)
	}

	if ev.Delete || iface == "" {
		return errors.Join(errs...)
	}

	lk := linkKey{target: ev.Target, iface: iface}
	state := f.states[lk]

	switch {
	case isAdminStatePath(ev.Path):
		if val, ok := normalizeStateValue(ev.Value); ok {
			state.adminState = val
			f.states[lk] = state
		}
	case isOperStatePath(ev.Path):
		curr, ok := normalizeStateValue(ev.Value)
		if !ok {
			return errors.Join(errs...)
		}

		isUp := curr == "up"
		if f.metrics != nil {
			f.metrics.SetInterfaceOperStatus(ev.Target, iface, isUp)
		}

		prev := state.operState
		state.operState = curr
		f.states[lk] = state

		if prev != "" && prev != curr {
			if err := f.emitTransition(ctx, ev, iface, prev, curr, state.adminState, key); err != nil {
				errs = append(errs, err)
			}
		}
	}

	return errors.Join(errs...)
}

func (f *Forwarder) emitTransition(
	ctx context.Context,
	ev gnmi.UpdateEvent,
	iface, prev, curr, adminState, key string,
) error {
	if f.metrics != nil {
		f.metrics.IncLinkTransition(ev.Target, iface, curr)
	}

	ts := ev.Timestamp
	if ts.IsZero() {
		ts = time.Now().UTC()
	}

	linkEv := LinkEvent{
		Target:        ev.Target,
		Interface:     iface,
		PreviousState: prev,
		CurrentState:  curr,
		AdminState:    adminState,
		Timestamp:     ts,
	}

	f.logger.Info("interface operational state changed",
		slog.String("target", ev.Target),
		slog.String("interface", iface),
		slog.String("previous_state", prev),
		slog.String("current_state", curr),
		slog.String("admin_state", adminState),
	)

	var errs []error
	if err := f.pub.PublishJSON(ctx, f.topics.LinkEvents, key, linkEv); err != nil {
		errs = append(errs, err)
	}

	if alert, ok := buildAlert(linkEv); ok {
		if err := f.pub.PublishJSON(ctx, f.topics.Alerts, key, alert); err != nil {
			errs = append(errs, err)
		}
	}

	return errors.Join(errs...)
}

func buildAlert(ev LinkEvent) (Alert, bool) {
	if ev.CurrentState != "up" {
		severity := "critical"
		if ev.AdminState == "disable" || ev.AdminState == "disabled" {
			severity = "warning"
		}
		return Alert{
			AlertName:     "InterfaceDown",
			Severity:      severity,
			Status:        "firing",
			Target:        ev.Target,
			Interface:     ev.Interface,
			PreviousState: ev.PreviousState,
			CurrentState:  ev.CurrentState,
			AdminState:    ev.AdminState,
			Summary:       fmt.Sprintf("%s %s transitioned %s -> %s", ev.Target, ev.Interface, ev.PreviousState, ev.CurrentState),
			Timestamp:     ev.Timestamp,
		}, true
	}

	if ev.PreviousState != "up" {
		return Alert{
			AlertName:     "InterfaceDown",
			Severity:      "resolved",
			Status:        "resolved",
			Target:        ev.Target,
			Interface:     ev.Interface,
			PreviousState: ev.PreviousState,
			CurrentState:  ev.CurrentState,
			AdminState:    ev.AdminState,
			Summary:       fmt.Sprintf("%s %s recovered %s -> %s", ev.Target, ev.Interface, ev.PreviousState, ev.CurrentState),
			Timestamp:     ev.Timestamp,
		}, true
	}

	return Alert{}, false
}

func partitionKey(target, iface string) string {
	if iface == "" {
		return target
	}
	return target + ":" + iface
}

func isOperStatePath(path string) bool {
	leaf := lastPathElementName(path)
	return leaf == "oper-state" || leaf == "oper-status"
}

func isAdminStatePath(path string) bool {
	leaf := lastPathElementName(path)
	return leaf == "admin-state" || leaf == "admin-status"
}

func lastPathElementName(path string) string {
	// Find the last '/' outside [...] key selectors so values like ethernet-1/11 are ignored.
	inBrackets := false
	lastSlash := -1
	for i := 0; i < len(path); i++ {
		switch path[i] {
		case '[':
			inBrackets = true
		case ']':
			inBrackets = false
		case '/':
			if !inBrackets {
				lastSlash = i
			}
		}
	}
	if lastSlash == -1 || lastSlash+1 >= len(path) {
		return ""
	}
	leaf := path[lastSlash+1:]
	if strings.ContainsRune(leaf, '[') {
		return ""
	}
	if _, after, hasPrefix := strings.Cut(leaf, ":"); hasPrefix {
		leaf = after
	}
	return leaf
}

func normalizeStateValue(raw any) (string, bool) {
	s, ok := raw.(string)
	if !ok {
		return "", false
	}
	s = strings.TrimSpace(s)
	if s == "" {
		return "", false
	}
	if _, after, hasPrefix := strings.Cut(s, ":"); hasPrefix {
		s = after
	}
	return strings.ToLower(s), true
}
