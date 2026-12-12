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
