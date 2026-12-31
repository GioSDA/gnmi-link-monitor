package gnmi

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"time"

	"github.com/GioSDA/gnmi-link-monitor/internal/metrics"
	gnmipb "github.com/openconfig/gnmi/proto/gnmi"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/keepalive"
)

const (
	defaultInitialBackoff   = 1 * time.Second
	defaultMaxBackoff       = 30 * time.Second
	defaultBackoffReset     = 30 * time.Second
	defaultKeepaliveTime    = 30 * time.Second
	defaultKeepaliveTimeout = 10 * time.Second
)

// UpdateEvent represents a normalized gNMI telemetry update or delete notification.
type UpdateEvent struct {
	Target    string            `json:"target"`
	Timestamp time.Time         `json:"timestamp"`
	Path      string            `json:"path"`
	Keys      map[string]string `json:"keys,omitempty"`
	Value     any               `json:"value,omitempty"`
	Synced    bool              `json:"synced"`
	Delete    bool              `json:"delete,omitempty"`
}

// SubscriptionSpec defines a single gNMI path subscription.
type SubscriptionSpec struct {
	Path           string
	Mode           gnmipb.SubscriptionMode
	SampleInterval time.Duration
}

// StreamConfig configures a multi-target gNMI streaming client.
type StreamConfig struct {
	Targets          []string
	Username         string
	Password         string
	TLS              TLSOptions
	Subscriptions    []SubscriptionSpec
	InitialBackoff   time.Duration
	MaxBackoff       time.Duration
	BackoffReset     time.Duration
	KeepaliveTime    time.Duration
	KeepaliveTimeout time.Duration
}

// DefaultInterfaceSubscriptions returns the default ON_CHANGE subscriptions for link monitoring.
func DefaultInterfaceSubscriptions() []SubscriptionSpec {
	return []SubscriptionSpec{
		{
			Path: "/interface[name=*]/oper-state",
			Mode: gnmipb.SubscriptionMode_ON_CHANGE,
		},
		{
			Path: "/interface[name=*]/admin-state",
			Mode: gnmipb.SubscriptionMode_ON_CHANGE,
		},
	}
}

// Client manages persistent gNMI Subscribe streams across multiple targets.
type Client struct {
	cfg          StreamConfig
	creds        credentials.TransportCredentials
	rpcCreds     MetadataCredentials
	subReq       *gnmipb.SubscribeRequest
	keepalive    keepalive.ClientParameters
	metrics      *metrics.Metrics
	logger       *slog.Logger
	initBack     time.Duration
	maxBackoff   time.Duration
	backoffReset time.Duration
}

// NewClient validates cfg and builds a reusable gNMI streaming client.
func NewClient(cfg StreamConfig, m *metrics.Metrics, logger *slog.Logger) (*Client, error) {
	if len(cfg.Targets) == 0 {
		return nil, errors.New("at least one gNMI target is required")
	}
	if cfg.Username == "" || cfg.Password == "" {
		return nil, errors.New("gNMI username and password are required")
	}

	subs := cfg.Subscriptions
	if len(subs) == 0 {
		subs = DefaultInterfaceSubscriptions()
	}

	subReq, err := BuildSubscribeRequest(subs)
	if err != nil {
		return nil, err
	}

	creds, err := NewTransportCredentials(cfg.TLS)
	if err != nil {
		return nil, fmt.Errorf("configure TLS: %w", err)
	}

	initBack := cfg.InitialBackoff
	if initBack <= 0 {
		initBack = defaultInitialBackoff
	}
	maxBack := cfg.MaxBackoff
	if maxBack <= 0 {
		maxBack = defaultMaxBackoff
	}
	if maxBack < initBack {
		maxBack = initBack
	}

	backoffReset := cfg.BackoffReset
	if backoffReset <= 0 {
		backoffReset = defaultBackoffReset
	}

	keepaliveTime := cfg.KeepaliveTime
	if keepaliveTime <= 0 {
		keepaliveTime = defaultKeepaliveTime
	}
	keepaliveTimeout := cfg.KeepaliveTimeout
	if keepaliveTimeout <= 0 {
		keepaliveTimeout = defaultKeepaliveTimeout
	}

	if logger == nil {
		logger = slog.Default()
	}

	return &Client{
		cfg:   cfg,
		creds: creds,
		rpcCreds: MetadataCredentials{
			Username:       cfg.Username,
			Password:       cfg.Password,
			AllowPlaintext: cfg.TLS.Insecure,
		},
		subReq: subReq,
		keepalive: keepalive.ClientParameters{
			Time:                keepaliveTime,
			Timeout:             keepaliveTimeout,
			PermitWithoutStream: false,
		},
		metrics:      m,
		logger:       logger,
		initBack:     initBack,
		maxBackoff:   maxBack,
		backoffReset: backoffReset,
	}, nil
}

// BuildSubscribeRequest compiles SubscriptionSpecs into a gNMI STREAM SubscribeRequest.
func BuildSubscribeRequest(specs []SubscriptionSpec) (*gnmipb.SubscribeRequest, error) {
	if len(specs) == 0 {
		return nil, errors.New("at least one subscription spec is required")
	}

	subs := make([]*gnmipb.Subscription, 0, len(specs))
	for _, spec := range specs {
		p, err := ParsePath(spec.Path)
		if err != nil {
			return nil, err
		}

		sub := &gnmipb.Subscription{
			Path: p,
			Mode: spec.Mode,
		}
		if spec.SampleInterval > 0 {
			sub.SampleInterval = uint64(spec.SampleInterval.Nanoseconds())
		}
		subs = append(subs, sub)
	}

	return &gnmipb.SubscribeRequest{
		Request: &gnmipb.SubscribeRequest_Subscribe{
			Subscribe: &gnmipb.SubscriptionList{
				Mode:         gnmipb.SubscriptionList_STREAM,
				Encoding:     gnmipb.Encoding_JSON_IETF,
				Subscription: subs,
			},
		},
	}, nil
}

// Run opens and maintains gNMI streams for all configured targets until ctx is cancelled.
func (c *Client) Run(ctx context.Context, out chan<- UpdateEvent) error {
	if out == nil {
		return errors.New("output channel must not be nil")
	}

	g, gCtx := errgroup.WithContext(ctx)
	for _, target := range c.cfg.Targets {
		g.Go(func() error {
			c.runTargetLoop(gCtx, target, out)
			return nil
		})
	}

	return g.Wait()
}

func (c *Client) runTargetLoop(ctx context.Context, target string, out chan<- UpdateEvent) {
	backoff := c.initBack
	log := c.logger.With(slog.String("target", target))

	for {
		if ctx.Err() != nil {
			c.setTargetUp(target, false)
			return
		}

		syncedFor, err := c.streamOnce(ctx, target, out)
		c.setTargetUp(target, false)

		if ctx.Err() != nil {
			return
		}

		if syncedFor >= c.backoffReset {
			// Reset backoff only after the session stayed synced long enough to be considered healthy.
			backoff = c.initBack
		}

		c.incReconnect(target)
		log.Warn("gNMI stream disconnected, retrying",
			slog.Any("error", err),
			slog.Duration("backoff", backoff),
		)

		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}

		backoff *= 2
		if backoff > c.maxBackoff {
			backoff = c.maxBackoff
		}
	}
}

func (c *Client) streamOnce(ctx context.Context, target string, out chan<- UpdateEvent) (syncedFor time.Duration, err error) {
	conn, err := grpc.NewClient(
		target,
		grpc.WithTransportCredentials(c.creds),
		grpc.WithPerRPCCredentials(c.rpcCreds),
		grpc.WithKeepaliveParams(c.keepalive),
	)
	if err != nil {
		return 0, fmt.Errorf("create gRPC client: %w", err)
	}
	defer func() { _ = conn.Close() }()

	stream, err := gnmipb.NewGNMIClient(conn).Subscribe(ctx)
	if err != nil {
		return 0, fmt.Errorf("open Subscribe stream: %w", err)
	}

	if err := stream.Send(c.subReq); err != nil {
		return 0, fmt.Errorf("send SubscribeRequest: %w", err)
	}

	var syncedAt time.Time
	defer func() {
		if !syncedAt.IsZero() {
			syncedFor = time.Since(syncedAt)
		}
	}()

	for {
		resp, err := stream.Recv()
		if err != nil {
			if errors.Is(err, io.EOF) {
				return 0, errors.New("stream closed by target (EOF)")
			}
			return 0, fmt.Errorf("recv SubscribeResponse: %w", err)
		}

		switch r := resp.GetResponse().(type) {
		case *gnmipb.SubscribeResponse_Update:
			if err := c.emitNotification(ctx, target, r.Update, !syncedAt.IsZero(), out); err != nil {
				return 0, err
			}
		case *gnmipb.SubscribeResponse_SyncResponse:
			if r.SyncResponse {
				if syncedAt.IsZero() {
					syncedAt = time.Now()
				}
				c.setTargetUp(target, true)
				c.logger.Info("gNMI target synced", slog.String("target", target))
			}
		case *gnmipb.SubscribeResponse_Error:
			return 0, fmt.Errorf("target returned gNMI error: %s", resp.String())
		}
	}
}

func (c *Client) emitNotification(
	ctx context.Context,
	target string,
	n *gnmipb.Notification,
	synced bool,
	out chan<- UpdateEvent,
) error {
	if n == nil {
		return nil
	}

	ts := time.Unix(0, n.GetTimestamp()).UTC()
	if n.GetTimestamp() == 0 {
		ts = time.Now().UTC()
	}
	prefix := n.GetPrefix()

	for _, upd := range n.GetUpdate() {
		pathStr, keys := FormatPath(prefix, upd.GetPath())
		leaves := expandLeafValues(pathStr, DecodeTypedValue(upd.GetVal()))
		for _, leaf := range leaves {
			ev := UpdateEvent{
				Target:    target,
				Timestamp: ts,
				Path:      leaf.path,
				Keys:      maps.Clone(keys),
				Value:     leaf.value,
				Synced:    synced,
			}
			c.incUpdate(target)
			if err := sendEvent(ctx, out, ev); err != nil {
				return err
			}
		}
	}

	for _, del := range n.GetDelete() {
		pathStr, keys := FormatPath(prefix, del)
		ev := UpdateEvent{
			Target:    target,
			Timestamp: ts,
			Path:      pathStr,
			Keys:      keys,
			Synced:    synced,
			Delete:    true,
		}
		c.incUpdate(target)
		if err := sendEvent(ctx, out, ev); err != nil {
			return err
		}
	}

	return nil
}

func sendEvent(ctx context.Context, out chan<- UpdateEvent, ev UpdateEvent) error {
	select {
	case out <- ev:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *Client) setTargetUp(target string, up bool) {
	if c.metrics != nil {
		c.metrics.SetTargetUp(target, up)
	}
}

func (c *Client) incUpdate(target string) {
	if c.metrics != nil {
		c.metrics.IncGNMIUpdate(target)
	}
}

func (c *Client) incReconnect(target string) {
	if c.metrics != nil {
		c.metrics.IncGNMIReconnect(target)
	}
}
