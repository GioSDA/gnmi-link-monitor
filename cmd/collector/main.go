package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/GioSDA/gnmi-link-monitor/internal/config"
	"github.com/GioSDA/gnmi-link-monitor/internal/gnmi"
	"github.com/GioSDA/gnmi-link-monitor/internal/kafka"
	"github.com/GioSDA/gnmi-link-monitor/internal/metrics"
	"github.com/GioSDA/gnmi-link-monitor/internal/monitor"
	"golang.org/x/sync/errgroup"
)

const (
	updatesBufferSize   = 256
	kafkaPingTimeout    = 5 * time.Second
	kafkaReadyInterval  = 10 * time.Second
	linkTransitionDelay = 500 * time.Millisecond
)

type kafkaPinger interface {
	Ping(ctx context.Context) error
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	logLevel := new(slog.LevelVar)
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: logLevel}))
	if err := run(ctx, logLevel, logger); err != nil {
		logger.Error("collector exited with error", slog.Any("error", err))
		os.Exit(1)
	}
	logger.Info("collector stopped")
}

func run(ctx context.Context, logLevel *slog.LevelVar, logger *slog.Logger) error {
	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	if logLevel != nil {
		logLevel.Set(cfg.LogLevel)
	}
	logger.Info("collector starting", slog.Any("config", cfg))

	m := metrics.New()
	m.Init(cfg.GNMITargets, []string{
		cfg.KafkaTopics.Interfaces,
		cfg.KafkaTopics.BGP,
		cfg.KafkaTopics.LinkEvents,
		cfg.KafkaTopics.Alerts,
	})

	producer, err := kafka.NewProducer(cfg.KafkaBrokers, m)
	if err != nil {
		return fmt.Errorf("init kafka producer: %w", err)
	}
	defer producer.Close()

	var kafkaReady atomic.Bool
	pingCtx, pingCancel := context.WithTimeout(ctx, kafkaPingTimeout)
	if err := producer.Ping(pingCtx); err != nil {
		logger.Warn("kafka broker not reachable at startup; continuing", slog.Any("error", err))
	} else {
		kafkaReady.Store(true)
		logger.Info("kafka broker reachable", slog.Any("brokers", cfg.KafkaBrokers))
	}
	pingCancel()

	gnmiClient, err := gnmi.NewClient(gnmi.StreamConfig{
		Targets:  cfg.GNMITargets,
		Username: cfg.GNMIUser,
		Password: cfg.GNMIPass,
		TLS: gnmi.TLSOptions{
			Insecure:   cfg.GNMIInsecure,
			SkipVerify: cfg.GNMITLSSkipVerify,
			CAFile:     cfg.GNMICAFile,
		},
	}, m, logger)
	if err != nil {
		return fmt.Errorf("init gnmi client: %w", err)
	}

	forwarder, err := monitor.NewForwarder(producer, cfg.KafkaTopics, m, logger, monitor.WithTransitionDelay(linkTransitionDelay))
	if err != nil {
		return fmt.Errorf("init link forwarder: %w", err)
	}

	updates := make(chan gnmi.UpdateEvent, updatesBufferSize)

	g, gCtx := errgroup.WithContext(ctx)

	m.SetReadyCheck(func() bool {
		return gCtx.Err() == nil && kafkaReady.Load() && m.SyncedTargets() > 0
	})
	m.SetReady(true)
	defer m.SetReady(false)

	g.Go(func() error {
		return metrics.Serve(gCtx, cfg.MetricsAddr, m, logger)
	})

	g.Go(func() error {
		monitorKafkaReadiness(gCtx, producer, &kafkaReady, kafkaReadyInterval, kafkaPingTimeout, logger)
		return nil
	})

	g.Go(func() error {
		defer close(updates)
		return gnmiClient.Run(gCtx, updates)
	})

	g.Go(func() error {
		return forwarder.Run(gCtx, updates)
	})

	if err := g.Wait(); err != nil {
		return fmt.Errorf("collector runtime error: %w", err)
	}

	logger.Info("collector shutting down")
	return nil
}

func monitorKafkaReadiness(
	ctx context.Context,
	p kafkaPinger,
	ready *atomic.Bool,
	interval, timeout time.Duration,
	logger *slog.Logger,
) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			pingCtx, cancel := context.WithTimeout(ctx, timeout)
			err := p.Ping(pingCtx)
			cancel()
			if ctx.Err() != nil {
				return
			}

			ok := err == nil
			prev := ready.Swap(ok)
			if ok && !prev {
				logger.Info("kafka broker reachable")
			} else if !ok && prev {
				logger.Warn("kafka broker unreachable", slog.Any("error", err))
			}
		}
	}
}
