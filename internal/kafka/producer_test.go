package kafka

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/GioSDA/gnmi-link-monitor/internal/metrics"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/twmb/franz-go/pkg/kgo"
)

type stubKGOClient struct {
	pingErr    error
	produceErr error
	records    []*kgo.Record
	closed     bool
}

func (s *stubKGOClient) Ping(_ context.Context) error {
	return s.pingErr
}

func (s *stubKGOClient) ProduceSync(_ context.Context, rs ...*kgo.Record) kgo.ProduceResults {
	s.records = append(s.records, rs...)
	results := make(kgo.ProduceResults, len(rs))
	for i, r := range rs {
		results[i] = kgo.ProduceResult{Record: r, Err: s.produceErr}
	}
	return results
}

func (s *stubKGOClient) Close() {
	s.closed = true
}

func TestNewProducer(t *testing.T) {
	if _, err := NewProducer(nil, nil); err == nil {
		t.Fatal("NewProducer(nil) expected error, got nil")
	}

	p, err := NewProducer([]string{"127.0.0.1:9092"}, nil)
	if err != nil {
		t.Fatalf("NewProducer() unexpected error: %v", err)
	}
	p.Close()
}

func TestProducer_PublishAndMetrics(t *testing.T) {
	stub := &stubKGOClient{}
	m := metrics.New()
	p := &Producer{client: stub, metrics: m}

	if err := p.Ping(context.Background()); err != nil {
		t.Fatalf("Ping() unexpected error: %v", err)
	}

	payload := struct {
		Target string `json:"target"`
		State  string `json:"state"`
	}{
		Target: "172.20.20.11:57400",
		State:  "down",
	}

	if err := p.PublishJSON(context.Background(), "events.link", "172.20.20.11:57400:ethernet-1/1", payload); err != nil {
		t.Fatalf("PublishJSON() unexpected error: %v", err)
	}

	if len(stub.records) != 1 {
		t.Fatalf("records len = %d, want 1", len(stub.records))
	}
	rec := stub.records[0]
	if rec.Topic != "events.link" {
		t.Errorf("record topic = %q, want events.link", rec.Topic)
	}
	if string(rec.Key) != "172.20.20.11:57400:ethernet-1/1" {
		t.Errorf("record key = %q", string(rec.Key))
	}
	if !strings.Contains(string(rec.Value), `"state":"down"`) {
		t.Errorf("record value = %q, want state down", string(rec.Value))
	}
	if got := testutil.ToFloat64(m.KafkaPublished.WithLabelValues("events.link")); got != 1 {
		t.Errorf("kafka_messages_published_total = %v, want 1", got)
	}

	stub.produceErr = errors.New("broker unavailable")
	if err := p.Publish(context.Background(), "alerts", "", []byte("down")); err == nil {
		t.Fatal("Publish() expected error, got nil")
	}
	if got := testutil.ToFloat64(m.KafkaErrors.WithLabelValues("alerts")); got != 1 {
		t.Errorf("kafka_publish_errors_total = %v, want 1", got)
	}

	p.Close()
	if !stub.closed {
		t.Error("expected Close() to close underlying client")
	}
}

func TestProducer_ValidationErrors(t *testing.T) {
	var nilProducer *Producer
	if err := nilProducer.Ping(context.Background()); err == nil {
		t.Error("nilProducer.Ping() expected error")
	}
	if err := nilProducer.Publish(context.Background(), "alerts", "", []byte("x")); err == nil {
		t.Error("nilProducer.Publish() expected error")
	}

	p := &Producer{client: &stubKGOClient{}}
	if err := p.Publish(context.Background(), "", "", []byte("x")); err == nil {
		t.Error("empty topic expected error")
	}
	if err := p.PublishJSON(context.Background(), "alerts", "", make(chan int)); err == nil {
		t.Error("unmarshalable JSON payload expected error")
	}
}
