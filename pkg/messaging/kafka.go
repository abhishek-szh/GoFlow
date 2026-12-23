package messaging

import (
	"context"
	"fmt"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

var (
	outboxPending = promauto.NewGauge(prometheus.GaugeOpts{Name: "goflow_outbox_pending", Help: "Events committed but not yet published."})
	published     = promauto.NewCounterVec(prometheus.CounterOpts{Name: "goflow_events_published_total", Help: "Publish attempts by result."}, []string{"type", "result"})
	consumed      = promauto.NewCounterVec(prometheus.CounterOpts{Name: "goflow_events_consumed_total", Help: "Consumed events by result."}, []string{"type", "result"})
	retries       = promauto.NewCounterVec(prometheus.CounterOpts{Name: "goflow_event_retries_total", Help: "Processing attempts that failed and were retried."}, []string{"type"})
	consumerLag   = promauto.NewGaugeVec(prometheus.GaugeOpts{Name: "goflow_kafka_consumer_lag", Help: "Records not yet processed, by topic."}, []string{"topic"})
)

// NewProducer returns a client that confirms every write with all in-sync replicas.
func NewProducer(brokers []string) (*kgo.Client, error) {
	return kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.RecordDeliveryTimeout(10*time.Second),
		kgo.ProducerLinger(0),
	)
}

func lagLoop(client *kgo.Client, group string) func(context.Context) (bool, error) {
	admin := kadm.NewClient(client)
	return func(ctx context.Context) (bool, error) {
		ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		lags, err := admin.Lag(ctx, group)
		if err != nil {
			return false, err
		}
		lag, ok := lags[group]
		if !ok || lag.Error() != nil {
			return false, fmt.Errorf("lag of %s: %w", group, lag.Error())
		}
		for topic, n := range lag.Lag.TotalByTopic() {
			consumerLag.WithLabelValues(topic).Set(float64(n.Lag))
		}
		return false, nil
	}
}
