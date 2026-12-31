package gnmi

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"log/slog"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GioSDA/gnmi-link-monitor/internal/metrics"
	gnmipb "github.com/openconfig/gnmi/proto/gnmi"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type mockGNMIServer struct {
	gnmipb.UnimplementedGNMIServer

	calls        atomic.Int32
	failFirst    bool
	wantUser     string
	wantPass     string
	receivedSubs chan *gnmipb.SubscribeRequest
	authErrCh    chan error
}

func (s *mockGNMIServer) Subscribe(stream grpc.BidiStreamingServer[gnmipb.SubscribeRequest, gnmipb.SubscribeResponse]) error {
	callNum := s.calls.Add(1)

	md, ok := metadata.FromIncomingContext(stream.Context())
	if !ok {
		err := status.Error(codes.Unauthenticated, "missing metadata")
		s.reportAuthErr(err)
		return err
	}
	users := md.Get("username")
	passes := md.Get("password")
	if len(users) == 0 || users[0] != s.wantUser || len(passes) == 0 || passes[0] != s.wantPass {
		err := status.Error(codes.Unauthenticated, "invalid credentials")
		s.reportAuthErr(err)
		return err
	}

	req, err := stream.Recv()
	if err != nil {
		return err
	}
	if s.receivedSubs != nil {
		select {
		case s.receivedSubs <- req:
		default:
		}
	}

	if s.failFirst && callNum == 1 {
		return status.Error(codes.Unavailable, "simulated stream drop")
	}

	// Send initial sync update, SyncResponse, then a live post-sync transition update.
	responses := []*gnmipb.SubscribeResponse{
		{
			Response: &gnmipb.SubscribeResponse_Update{
				Update: &gnmipb.Notification{
					Timestamp: time.Date(2026, 12, 11, 21, 45, 0, 0, time.UTC).UnixNano(),
					Update: []*gnmipb.Update{
						{
							Path: &gnmipb.Path{
								Elem: []*gnmipb.PathElem{
									{Name: "interface", Key: map[string]string{"name": "ethernet-1/1"}},
									{Name: "oper-state"},
								},
							},
							Val: &gnmipb.TypedValue{
								Value: &gnmipb.TypedValue_StringVal{StringVal: "up"},
							},
						},
					},
				},
			},
		},
		{
			Response: &gnmipb.SubscribeResponse_SyncResponse{SyncResponse: true},
		},
		{
			Response: &gnmipb.SubscribeResponse_Update{
				Update: &gnmipb.Notification{
					Timestamp: time.Date(2026, 12, 11, 21, 45, 5, 0, time.UTC).UnixNano(),
					Update: []*gnmipb.Update{
						{
							Path: &gnmipb.Path{
								Elem: []*gnmipb.PathElem{
									{Name: "interface", Key: map[string]string{"name": "ethernet-1/1"}},
									{Name: "oper-state"},
								},
							},
							Val: &gnmipb.TypedValue{
								Value: &gnmipb.TypedValue_JsonIetfVal{JsonIetfVal: []byte(`"down"`)},
							},
						},
					},
				},
			},
		},
	}

	for _, resp := range responses {
		if err := stream.Send(resp); err != nil {
			return err
		}
	}

	// Keep stream open until client cancels.
	<-stream.Context().Done()
	return nil
}

func (s *mockGNMIServer) reportAuthErr(err error) {
	if s.authErrCh == nil {
		return
	}
	select {
	case s.authErrCh <- err:
	default:
	}
}

func startMockGNMIServer(t *testing.T, srv *mockGNMIServer, creds credentials.TransportCredentials) string {
	t.Helper()

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}

	var opts []grpc.ServerOption
	if creds != nil {
		opts = append(opts, grpc.Creds(creds))
	}
	grpcSrv := grpc.NewServer(opts...)
	gnmipb.RegisterGNMIServer(grpcSrv, srv)

	go func() {
		_ = grpcSrv.Serve(lis)
	}()

	t.Cleanup(func() {
		grpcSrv.Stop()
		_ = lis.Close()
	})

	return lis.Addr().String()
}

func TestParsePath_And_FormatPath(t *testing.T) {
	p, err := ParsePath("/interface[name=ethernet-1/1]/oper-state")
	if err != nil {
		t.Fatalf("ParsePath() unexpected error: %v", err)
	}
	if len(p.GetElem()) != 2 {
		t.Fatalf("len(Elem) = %d, want 2", len(p.GetElem()))
	}
	if p.GetElem()[0].GetName() != "interface" || p.GetElem()[0].GetKey()["name"] != "ethernet-1/1" {
		t.Fatalf("unexpected first elem: %+v", p.GetElem()[0])
	}
	if p.GetElem()[1].GetName() != "oper-state" {
		t.Fatalf("unexpected second elem: %+v", p.GetElem()[1])
	}

	formatted, keys := FormatPath(nil, p)
	if formatted != "/interface[name=ethernet-1/1]/oper-state" {
		t.Errorf("FormatPath() = %q", formatted)
	}
	if keys["name"] != "ethernet-1/1" {
		t.Errorf("keys[name] = %q, want ethernet-1/1", keys["name"])
	}

	for _, bad := range []string{"", "/", "/interface[name=unclosed", "/[name=missing]"} {
		if _, err := ParsePath(bad); err == nil {
			t.Errorf("ParsePath(%q) expected error, got nil", bad)
		}
	}
}

func TestClient_StreamTLSAndReconnect(t *testing.T) {
	pki := generateTestPKI(t)
	srvCreds := credentials.NewTLS(&tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{pki.serverCert},
	})

	mockSrv := &mockGNMIServer{
		failFirst:    true,
		wantUser:     "admin",
		wantPass:     "NokiaSrl1!",
		receivedSubs: make(chan *gnmipb.SubscribeRequest, 4),
		authErrCh:    make(chan error, 1),
	}
	addr := startMockGNMIServer(t, mockSrv, srvCreds)

	m := metrics.New()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	client, err := NewClient(StreamConfig{
		Targets:        []string{addr},
		Username:       "admin",
		Password:       "NokiaSrl1!",
		TLS:            TLSOptions{CAFile: pki.caFile},
		InitialBackoff: 10 * time.Millisecond,
		MaxBackoff:     50 * time.Millisecond,
	}, m, logger)
	if err != nil {
		t.Fatalf("NewClient() error: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	out := make(chan UpdateEvent, 8)
	errCh := make(chan error, 1)
	go func() {
		errCh <- client.Run(ctx, out)
	}()

	var events []UpdateEvent
	deadline := time.After(3 * time.Second)
	for len(events) < 2 {
		select {
		case err := <-mockSrv.authErrCh:
			t.Fatalf("mock server auth error: %v", err)
		case ev := <-out:
			events = append(events, ev)
		case <-deadline:
			t.Fatalf("timed out waiting for 2 events; got %d", len(events))
		}
	}

	if events[0].Synced || events[0].Value != "up" {
		t.Errorf("first event = %+v, want Synced=false Value=up", events[0])
	}
	if !events[1].Synced || events[1].Value != "down" {
		t.Errorf("second event = %+v, want Synced=true Value=down", events[1])
	}
	if events[1].Keys["name"] != "ethernet-1/1" {
		t.Errorf("second event keys = %v, want name=ethernet-1/1", events[1].Keys)
	}

	// Confirm SubscribeRequest used STREAM mode with 2 default interface paths.
	subReq := <-mockSrv.receivedSubs
	if subReq.GetSubscribe().GetMode() != gnmipb.SubscriptionList_STREAM {
		t.Errorf("subscription mode = %v, want STREAM", subReq.GetSubscribe().GetMode())
	}
	if len(subReq.GetSubscribe().GetSubscription()) != 2 {
		t.Errorf("subscription count = %d, want 2", len(subReq.GetSubscribe().GetSubscription()))
	}

	// Confirm metrics recorded the sync, 2 updates, and 1 reconnect.
	if got := testutil.ToFloat64(m.TargetUp.WithLabelValues(addr)); got != 1 {
		t.Errorf("gnmi_target_up = %v, want 1", got)
	}
	if got := testutil.ToFloat64(m.GNMIUpdates.WithLabelValues(addr)); got != 2 {
		t.Errorf("gnmi_updates_total = %v, want 2", got)
	}
	if got := testutil.ToFloat64(m.GNMIReconnects.WithLabelValues(addr)); got != 1 {
		t.Errorf("gnmi_reconnects_total = %v, want 1", got)
	}

	cancel()
	select {
	case err := <-errCh:
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Fatalf("Client.Run() unexpected error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Client.Run() did not stop after cancel")
	}

	if got := testutil.ToFloat64(m.TargetUp.WithLabelValues(addr)); got != 0 {
		t.Errorf("gnmi_target_up after shutdown = %v, want 0", got)
	}
}

func TestExpandLeafValues_JSONIETFObjects(t *testing.T) {
	base := "/srl_nokia-interfaces:interface[name=ethernet-1/11]"

	t.Run("single leaf object", func(t *testing.T) {
		got := expandLeafValues(base, map[string]any{"oper-state": "down"})
		if len(got) != 1 || got[0].path != base+"/oper-state" || got[0].value != "down" {
			t.Fatalf("unexpected leaves: %+v", got)
		}
	})

	t.Run("multi-leaf object emits deterministically", func(t *testing.T) {
		got := expandLeafValues(base, map[string]any{
			"oper-state":  "down",
			"admin-state": "disable",
		})
		if len(got) != 2 {
			t.Fatalf("len(leaves) = %d, want 2", len(got))
		}
		if got[0].path != base+"/admin-state" || got[0].value != "disable" {
			t.Errorf("leaf[0] = %+v, want admin-state=disable", got[0])
		}
		if got[1].path != base+"/oper-state" || got[1].value != "down" {
			t.Errorf("leaf[1] = %+v, want oper-state=down", got[1])
		}
	})

	t.Run("nested object", func(t *testing.T) {
		got := expandLeafValues("/interfaces/interface[name=ethernet-1/1]", map[string]any{
			"state": map[string]any{"oper-status": "DOWN"},
		})
		if len(got) != 1 || got[0].path != "/interfaces/interface[name=ethernet-1/1]/state/oper-status" || got[0].value != "DOWN" {
			t.Fatalf("unexpected leaves: %+v", got)
		}
	})

	t.Run("root path avoids double slash", func(t *testing.T) {
		got := expandLeafValues("/", map[string]any{"oper-state": "up"})
		if len(got) != 1 || got[0].path != "/oper-state" || got[0].value != "up" {
			t.Fatalf("unexpected leaves: %+v", got)
		}
	})

	t.Run("empty object and slice values preserved", func(t *testing.T) {
		empty := expandLeafValues(base, map[string]any{})
		if len(empty) != 1 || empty[0].path != base {
			t.Fatalf("empty object leaves = %+v", empty)
		}
		slice := expandLeafValues(base, map[string]any{"list": []any{"a", "b"}})
		if len(slice) != 1 || slice[0].path != base+"/list" {
			t.Fatalf("slice leaves = %+v", slice)
		}
		if vals, ok := slice[0].value.([]any); !ok || len(vals) != 2 {
			t.Fatalf("slice value = %#v, want []any len 2", slice[0].value)
		}
	})

	t.Run("scalar unchanged", func(t *testing.T) {
		got := expandLeafValues(base+"/oper-state", "up")
		if len(got) != 1 || got[0].path != base+"/oper-state" || got[0].value != "up" {
			t.Fatalf("unexpected leaves: %+v", got)
		}
	})
}

func TestClient_EmitNotification_SRLinuxJSONIETFContainer(t *testing.T) {
	m := metrics.New()
	c := &Client{metrics: m}
	out := make(chan UpdateEvent, 4)

	notif := &gnmipb.Notification{
		Timestamp: time.Date(2026, 12, 19, 7, 48, 3, 476050851, time.UTC).UnixNano(),
		Update: []*gnmipb.Update{
			{
				Path: &gnmipb.Path{
					Elem: []*gnmipb.PathElem{
						{Name: "srl_nokia-interfaces:interface", Key: map[string]string{"name": "ethernet-1/11"}},
					},
				},
				Val: &gnmipb.TypedValue{
					Value: &gnmipb.TypedValue_JsonIetfVal{
						JsonIetfVal: []byte(`{"oper-state":"down","admin-state":"disable"}`),
					},
				},
			},
		},
	}

	target := "172.20.20.13:57400"
	if err := c.emitNotification(context.Background(), target, notif, false, out); err != nil {
		t.Fatalf("emitNotification() error: %v", err)
	}

	if len(out) != 2 {
		t.Fatalf("emitted events = %d, want 2", len(out))
	}

	ev1 := <-out
	ev2 := <-out

	if ev1.Path != "/srl_nokia-interfaces:interface[name=ethernet-1/11]/admin-state" || ev1.Value != "disable" {
		t.Errorf("ev1 = %+v, want admin-state=disable", ev1)
	}
	if ev2.Path != "/srl_nokia-interfaces:interface[name=ethernet-1/11]/oper-state" || ev2.Value != "down" {
		t.Errorf("ev2 = %+v, want oper-state=down", ev2)
	}
	if ev1.Keys["name"] != "ethernet-1/11" || ev2.Keys["name"] != "ethernet-1/11" {
		t.Errorf("expected name=ethernet-1/11 keys on both events, got %v and %v", ev1.Keys, ev2.Keys)
	}

	// Keys maps must not alias across emitted leaf events.
	ev1.Keys["name"] = "mutated"
	if ev2.Keys["name"] != "ethernet-1/11" {
		t.Errorf("ev2.Keys aliased ev1.Keys: %v", ev2.Keys)
	}

	if got := testutil.ToFloat64(m.GNMIUpdates.WithLabelValues(target)); got != 2 {
		t.Errorf("gnmi_updates_total = %v, want 2", got)
	}
}

func TestNewClient_KeepaliveParams(t *testing.T) {
	baseCfg := func() StreamConfig {
		return StreamConfig{
			Targets:  []string{"127.0.0.1:57400"},
			Username: "admin",
			Password: "secret",
			TLS:      TLSOptions{Insecure: true},
		}
	}

	t.Run("defaults", func(t *testing.T) {
		c, err := NewClient(baseCfg(), nil, nil)
		if err != nil {
			t.Fatalf("NewClient() error: %v", err)
		}
		if c.keepalive.Time != defaultKeepaliveTime {
			t.Errorf("keepalive.Time = %v, want %v", c.keepalive.Time, defaultKeepaliveTime)
		}
		if c.keepalive.Timeout != defaultKeepaliveTimeout {
			t.Errorf("keepalive.Timeout = %v, want %v", c.keepalive.Timeout, defaultKeepaliveTimeout)
		}
		if c.keepalive.PermitWithoutStream {
			t.Error("expected keepalive.PermitWithoutStream to be false")
		}
	})

	t.Run("negative values fall back to defaults", func(t *testing.T) {
		cfg := baseCfg()
		cfg.KeepaliveTime = -5 * time.Second
		cfg.KeepaliveTimeout = -2 * time.Second

		c, err := NewClient(cfg, nil, nil)
		if err != nil {
			t.Fatalf("NewClient() error: %v", err)
		}
		if c.keepalive.Time != defaultKeepaliveTime {
			t.Errorf("keepalive.Time = %v, want %v", c.keepalive.Time, defaultKeepaliveTime)
		}
		if c.keepalive.Timeout != defaultKeepaliveTimeout {
			t.Errorf("keepalive.Timeout = %v, want %v", c.keepalive.Timeout, defaultKeepaliveTimeout)
		}
	})

	t.Run("custom values preserved", func(t *testing.T) {
		cfg := baseCfg()
		cfg.KeepaliveTime = 45 * time.Second
		cfg.KeepaliveTimeout = 15 * time.Second

		c, err := NewClient(cfg, nil, nil)
		if err != nil {
			t.Fatalf("NewClient() error: %v", err)
		}
		if c.keepalive.Time != 45*time.Second {
			t.Errorf("keepalive.Time = %v, want 45s", c.keepalive.Time)
		}
		if c.keepalive.Timeout != 15*time.Second {
			t.Errorf("keepalive.Timeout = %v, want 15s", c.keepalive.Timeout)
		}
	})
}

type flakySyncGNMIServer struct {
	gnmipb.UnimplementedGNMIServer
	onCall func(callNum int, stream grpc.BidiStreamingServer[gnmipb.SubscribeRequest, gnmipb.SubscribeResponse]) error
	calls  atomic.Int32
}

func (s *flakySyncGNMIServer) Subscribe(stream grpc.BidiStreamingServer[gnmipb.SubscribeRequest, gnmipb.SubscribeResponse]) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	return s.onCall(int(s.calls.Add(1)), stream)
}

func startFlakyGNMIServer(t *testing.T, srv *flakySyncGNMIServer) string {
	t.Helper()

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	grpcSrv := grpc.NewServer()
	gnmipb.RegisterGNMIServer(grpcSrv, srv)
	go func() {
		_ = grpcSrv.Serve(lis)
	}()
	t.Cleanup(func() {
		grpcSrv.Stop()
		_ = lis.Close()
	})
	return lis.Addr().String()
}

func TestClient_BackoffRequiresSustainedSync(t *testing.T) {
	t.Run("default backoff reset window", func(t *testing.T) {
		c, err := NewClient(StreamConfig{
			Targets:      []string{"127.0.0.1:57400"},
			Username:     "admin",
			Password:     "secret",
			TLS:          TLSOptions{Insecure: true},
			BackoffReset: -1 * time.Second,
		}, nil, nil)
		if err != nil {
			t.Fatalf("NewClient() error: %v", err)
		}
		if c.backoffReset != defaultBackoffReset {
			t.Errorf("backoffReset = %v, want %v", c.backoffReset, defaultBackoffReset)
		}
	})

	t.Run("immediate drop after SyncResponse keeps backing off", func(t *testing.T) {
		callTimes := make(chan time.Time, 4)
		srv := &flakySyncGNMIServer{
			onCall: func(_ int, stream grpc.BidiStreamingServer[gnmipb.SubscribeRequest, gnmipb.SubscribeResponse]) error {
				callTimes <- time.Now()
				if err := stream.Send(&gnmipb.SubscribeResponse{
					Response: &gnmipb.SubscribeResponse_SyncResponse{SyncResponse: true},
				}); err != nil {
					return err
				}
				return status.Error(codes.Unavailable, "dropped right after sync")
			},
		}
		addr := startFlakyGNMIServer(t, srv)

		logger := slog.New(slog.NewTextHandler(io.Discard, nil))
		client, err := NewClient(StreamConfig{
			Targets:        []string{addr},
			Username:       "admin",
			Password:       "secret",
			TLS:            TLSOptions{Insecure: true},
			InitialBackoff: 30 * time.Millisecond,
			MaxBackoff:     120 * time.Millisecond,
			BackoffReset:   200 * time.Millisecond,
		}, nil, logger)
		if err != nil {
			t.Fatalf("NewClient() error: %v", err)
		}

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		out := make(chan UpdateEvent, 4)
		done := make(chan error, 1)
		go func() {
			done <- client.Run(ctx, out)
		}()

		var times []time.Time
		deadline := time.After(2 * time.Second)
		for len(times) < 4 {
			select {
			case ts := <-callTimes:
				times = append(times, ts)
			case <-deadline:
				t.Fatalf("timed out waiting for 4 attempts, got %d", len(times))
			}
		}
		cancel()
		if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
			t.Fatalf("Client.Run() unexpected error: %v", err)
		}

		gap23 := times[2].Sub(times[1])
		gap34 := times[3].Sub(times[2])
		if gap23 < 45*time.Millisecond {
			t.Errorf("second reconnect gap = %v, want >= 45ms (expected 60ms backoff)", gap23)
		}
		if gap34 < 90*time.Millisecond {
			t.Errorf("third reconnect gap = %v, want >= 90ms (expected 120ms backoff)", gap34)
		}
	})

	t.Run("sustained sync resets backoff to initial", func(t *testing.T) {
		droppedAt := make(chan time.Time, 1)
		reconnectedAt := make(chan time.Time, 1)
		srv := &flakySyncGNMIServer{
			onCall: func(callNum int, stream grpc.BidiStreamingServer[gnmipb.SubscribeRequest, gnmipb.SubscribeResponse]) error {
				switch callNum {
				case 1, 2:
					return status.Error(codes.Unavailable, "initial failure")
				case 3:
					if err := stream.Send(&gnmipb.SubscribeResponse{
						Response: &gnmipb.SubscribeResponse_SyncResponse{SyncResponse: true},
					}); err != nil {
						return err
					}
					time.Sleep(80 * time.Millisecond)
					droppedAt <- time.Now()
					return status.Error(codes.Unavailable, "drop after sustained sync")
				default:
					reconnectedAt <- time.Now()
					<-stream.Context().Done()
					return nil
				}
			},
		}
		addr := startFlakyGNMIServer(t, srv)

		logger := slog.New(slog.NewTextHandler(io.Discard, nil))
		client, err := NewClient(StreamConfig{
			Targets:        []string{addr},
			Username:       "admin",
			Password:       "secret",
			TLS:            TLSOptions{Insecure: true},
			InitialBackoff: 20 * time.Millisecond,
			MaxBackoff:     120 * time.Millisecond,
			BackoffReset:   60 * time.Millisecond,
		}, nil, logger)
		if err != nil {
			t.Fatalf("NewClient() error: %v", err)
		}

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		out := make(chan UpdateEvent, 4)
		done := make(chan error, 1)
		go func() {
			done <- client.Run(ctx, out)
		}()

		var dropTS, reconnTS time.Time
		deadline := time.After(2 * time.Second)
		select {
		case dropTS = <-droppedAt:
		case <-deadline:
			t.Fatal("timed out waiting for sustained sync drop")
		}
		select {
		case reconnTS = <-reconnectedAt:
		case <-deadline:
			t.Fatal("timed out waiting for reconnect after sustained sync")
		}
		cancel()
		if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
			t.Fatalf("Client.Run() unexpected error: %v", err)
		}

		gap := reconnTS.Sub(dropTS)
		if gap > 60*time.Millisecond {
			t.Errorf("reconnect gap after sustained sync = %v, want <= 60ms (expected reset to 20ms)", gap)
		}
	})
}
