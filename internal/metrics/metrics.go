// Package metrics defines Prometheus metrics and serves HTTP observability endpoints.
package metrics

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

const (
	defaultReadHeaderTimeout = 5 * time.Second
	defaultWriteTimeout      = 30 * time.Second
	defaultIdleTimeout       = 60 * time.Second
	defaultShutdownTimeout   = 5 * time.Second
)

// Metrics holds the Prometheus registry and collector metric vectors.
type Metrics struct {
	Registry *prometheus.Registry

	TargetUp            *prometheus.GaugeVec
	InterfaceOperStatus *prometheus.GaugeVec
	LinkTransitions     *prometheus.CounterVec
	GNMIUpdates         *prometheus.CounterVec
	GNMIReconnects      *prometheus.CounterVec
	KafkaPublished      *prometheus.CounterVec
	KafkaErrors         *prometheus.CounterVec

	ready      atomic.Bool
	readyCheck atomic.Pointer[func() bool]

	mu        sync.RWMutex
	targetsUp map[string]struct{}
}

// New creates a Metrics instance backed by an isolated Prometheus registry.
func New() *Metrics {
	reg := prometheus.NewRegistry()
	reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)

	m := &Metrics{
		Registry:  reg,
		targetsUp: make(map[string]struct{}),
		TargetUp: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "gnmi_target_up",
			Help: "Whether the gNMI target stream is currently connected and synced (1 = up, 0 = down).",
		}, []string{"target"}),
		InterfaceOperStatus: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "gnmi_interface_oper_status",
			Help: "Current operational status of a monitored interface (1 = up, 0 = down).",
		}, []string{"target", "interface"}),
		LinkTransitions: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gnmi_link_transitions_total",
			Help: "Total number of observed interface operational state transitions.",
		}, []string{"target", "interface", "state"}),
		GNMIUpdates: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gnmi_updates_total",
			Help: "Total number of gNMI telemetry updates processed per target.",
		}, []string{"target"}),
		GNMIReconnects: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gnmi_reconnects_total",
			Help: "Total number of gNMI stream reconnection attempts per target.",
		}, []string{"target"}),
		KafkaPublished: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "kafka_messages_published_total",
			Help: "Total number of messages successfully published to Kafka.",
		}, []string{"topic"}),
		KafkaErrors: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "kafka_publish_errors_total",
			Help: "Total number of Kafka publish failures.",
		}, []string{"topic"}),
	}

	reg.MustRegister(
		m.TargetUp,
		m.InterfaceOperStatus,
		m.LinkTransitions,
		m.GNMIUpdates,
		m.GNMIReconnects,
		m.KafkaPublished,
		m.KafkaErrors,
	)

	return m
}

// SetReady updates the lifecycle readiness flag reported by /readyz.
func (m *Metrics) SetReady(ready bool) {
	m.ready.Store(ready)
}

// SetReadyCheck registers an optional predicate that must return true (in addition
// to SetReady(true)) for /readyz to report ready. Passing nil clears the predicate.
func (m *Metrics) SetReadyCheck(check func() bool) {
	if check == nil {
		m.readyCheck.Store(nil)
		return
	}
	m.readyCheck.Store(&check)
}

// Ready reports the current readiness state.
func (m *Metrics) Ready() bool {
	if !m.ready.Load() {
		return false
	}
	if check := m.readyCheck.Load(); check != nil {
		return (*check)()
	}
	return true
}

// Init pre-initializes target gauges and Kafka counters to 0 for configured labels
// so Prometheus rate()/increase() queries observe the first increment.
func (m *Metrics) Init(targets, topics []string) {
	for _, target := range targets {
		if target == "" {
			continue
		}
		m.SetTargetUp(target, false)
	}
	for _, topic := range topics {
		if topic == "" {
			continue
		}
		m.KafkaPublished.WithLabelValues(topic).Add(0)
		m.KafkaErrors.WithLabelValues(topic).Add(0)
	}
}

// SetTargetUp sets gnmi_target_up to 1 (up) or 0 (down) and updates the synced target set.
func (m *Metrics) SetTargetUp(target string, up bool) {
	m.TargetUp.WithLabelValues(target).Set(boolGauge(up))
	m.mu.Lock()
	if up {
		m.targetsUp[target] = struct{}{}
	} else {
		delete(m.targetsUp, target)
	}
	m.mu.Unlock()
}

// SyncedTargets returns the number of targets currently marked up/synced.
func (m *Metrics) SyncedTargets() int {
	m.mu.RLock()
	n := len(m.targetsUp)
	m.mu.RUnlock()
	return n
}

// SetInterfaceOperStatus sets gnmi_interface_oper_status to 1 (up) or 0 (down).
func (m *Metrics) SetInterfaceOperStatus(target, iface string, up bool) {
	m.InterfaceOperStatus.WithLabelValues(target, iface).Set(boolGauge(up))
}

// IncLinkTransition increments gnmi_link_transitions_total for a state transition.
func (m *Metrics) IncLinkTransition(target, iface, state string) {
	m.LinkTransitions.WithLabelValues(target, iface, state).Inc()
}

// IncGNMIUpdate increments gnmi_updates_total for target.
func (m *Metrics) IncGNMIUpdate(target string) {
	m.GNMIUpdates.WithLabelValues(target).Inc()
}

// IncGNMIReconnect increments gnmi_reconnects_total for target.
func (m *Metrics) IncGNMIReconnect(target string) {
	m.GNMIReconnects.WithLabelValues(target).Inc()
}

// IncKafkaPublished increments kafka_messages_published_total for topic.
func (m *Metrics) IncKafkaPublished(topic string) {
	m.KafkaPublished.WithLabelValues(topic).Inc()
}

// IncKafkaError increments kafka_publish_errors_total for topic.
func (m *Metrics) IncKafkaError(topic string) {
	m.KafkaErrors.WithLabelValues(topic).Inc()
}

// Handler returns an HTTP handler exposing /metrics, /healthz, and /readyz.
func (m *Metrics) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.HandlerFor(m.Registry, promhttp.HandlerOpts{}))
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSONStatus(w, http.StatusOK, "ok")
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if !m.Ready() {
			writeJSONStatus(w, http.StatusServiceUnavailable, "not ready")
			return
		}
		writeJSONStatus(w, http.StatusOK, "ready")
	})
	return mux
}

// NewServer constructs an HTTP server configured for the observability endpoints.
func NewServer(addr string, m *Metrics) *http.Server {
	return &http.Server{
		Addr:              addr,
		Handler:           m.Handler(),
		ReadHeaderTimeout: defaultReadHeaderTimeout,
		WriteTimeout:      defaultWriteTimeout,
		IdleTimeout:       defaultIdleTimeout,
	}
}

// Serve runs the metrics HTTP server until ctx is cancelled, then shuts down gracefully.
func Serve(ctx context.Context, addr string, m *Metrics, logger *slog.Logger) error {
	if m == nil {
		return errors.New("metrics must not be nil")
	}
	if logger == nil {
		logger = slog.Default()
	}

	lis, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("listen metrics server on %q: %w", addr, err)
	}

	srv := NewServer(lis.Addr().String(), m)
	errCh := make(chan error, 1)

	go func() {
		logger.Info("metrics server listening", slog.String("addr", srv.Addr))
		if err := srv.Serve(lis); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
			return
		}
		errCh <- nil
	}()

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
		m.SetReady(false)
		shutdownCtx, cancel := context.WithTimeout(context.Background(), defaultShutdownTimeout)
		defer cancel()

		if err := srv.Shutdown(shutdownCtx); err != nil {
			return fmt.Errorf("shutdown metrics server: %w", err)
		}
		return <-errCh
	}
}

func boolGauge(v bool) float64 {
	if v {
		return 1
	}
	return 0
}

func writeJSONStatus(w http.ResponseWriter, statusCode int, status string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)
	_, _ = fmt.Fprintf(w, "{\"status\":%q}\n", status)
}
