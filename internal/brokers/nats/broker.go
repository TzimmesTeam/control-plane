package nats

import (
	"context"

	"errors"
	"fmt"
	"log/slog"
	"os"
	"runtime/debug"
	"time"

	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/TzimmesTeam/control-plane/internal/domain/events"
	"github.com/TzimmesTeam/control-plane/internal/domain/models"
)

const (
	nativeSuffix = ".cashflow.v3.s3tasks"
	taskSuffix   = ".cashflow.v3.tasks"
	eventSuffix  = ".cashflow.v3.events"
)

type EventHandler interface {
	HandleResult(context.Context, *events.Result) error
}
type Broker struct {
	nc        *natsgo.Conn
	js        jetstream.JetStream
	stream    string
	prefix    string
	log       *slog.Logger
	consumers []jetstream.ConsumeContext
}

func New(ctx context.Context, url, stream, prefix string, log *slog.Logger) (*Broker, error) {
	if stream == "" || prefix == "" {
		return nil, fmt.Errorf("NATS stream and prefix are required")
	}
	nc, err := natsgo.Connect(url, natsgo.Name("control-plane"), natsgo.Timeout(5*time.Second), natsgo.MaxReconnects(-1))
	if err != nil {
		return nil, err
	}
	js, err := jetstream.New(nc)
	if err != nil {
		nc.Close()
		return nil, err
	}
	_, err = js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{Name: stream, Subjects: []string{prefix + taskSuffix, prefix + nativeSuffix, prefix + eventSuffix}, Retention: jetstream.WorkQueuePolicy, Storage: jetstream.FileStorage, Duplicates: 10 * time.Minute})
	if err != nil {
		nc.Close()
		return nil, err
	}
	return &Broker{nc: nc, js: js, stream: stream, prefix: prefix, log: log}, nil
}
func (b *Broker) PublishTask(ctx context.Context, value *models.Task) error {
	data, err := marshalTask(value)
	if err != nil {
		return err
	}
	suffix := taskSuffix
	if value.ResultBucket != "" {
		suffix = nativeSuffix
	}
	_, err = b.js.Publish(ctx, b.prefix+suffix, data, jetstream.WithMsgID(value.ID))
	return err
}
func (b *Broker) Ping(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !b.nc.IsConnected() {
		return fmt.Errorf("NATS disconnected")
	}
	return nil
}
func (b *Broker) Start(ctx, consumerCtx context.Context, handler EventHandler) error {
	ackWait := time.Minute
	if os.Getenv("CP_TEST_DROP_ACK") == "true" {
		ackWait = 3 * time.Second
	}

	consumer, err := b.js.CreateOrUpdateConsumer(ctx, b.stream, jetstream.ConsumerConfig{
		Durable: "control-plane-cashflow-v3", FilterSubject: b.prefix + eventSuffix,
		AckPolicy: jetstream.AckExplicitPolicy, MaxDeliver: -1, AckWait: ackWait, MaxAckPending: 32,
	})
	if err != nil {
		return err
	}
	// A large pull can reserve all 32 pending messages for one replica.
	consumption, err := consumer.Consume(func(msg jetstream.Msg) {
		b.handleMessage(consumerCtx, handler, msg)
	}, jetstream.PullMaxMessages(4))
	if err != nil {
		return err
	}
	b.consumers = append(b.consumers, consumption)
	return nil
}
func (b *Broker) handleMessage(consumerCtx context.Context, handler EventHandler, msg jetstream.Msg) {
	// Dense schedules can take longer than AckWait to validate and publish to S3.
	// Stop the heartbeat before settling the delivery, including on cancellation.
	handleCtx, cancel := context.WithTimeout(consumerCtx, 4*time.Minute)
	done := b.extendDelivery(handleCtx, msg)
	routeErr := b.route(handleCtx, handler, msg.Data())
	cancel()
	<-done
	var settle error
	switch {
	case errors.Is(routeErr, models.ErrInvalid):
		settle = msg.Term()
	case routeErr != nil:
		settle = msg.NakWithDelay(2 * time.Second)
	default:
		if os.Getenv("CP_TEST_DROP_ACK") == "true" {
			if meta, err := msg.Metadata(); err == nil {
				if meta.NumDelivered == 1 {
					b.log.Info("test dropped result ACK", "sequence", meta.Sequence.Stream)
					return
				}
				b.log.Info("test redelivered result", "sequence", meta.Sequence.Stream)
			}
		}
		settle = msg.Ack()
	}
	if routeErr != nil {
		b.log.Error("handle worker result", "subject", msg.Subject(), "error", routeErr)
	}
	if settle != nil {
		b.log.Error("settle worker result", "error", settle)
	}
}
func (b *Broker) route(ctx context.Context, handler EventHandler, data []byte) (err error) {
	defer func() {
		if value := recover(); value != nil {
			b.log.Error("event handler panic", "panic", value, "stack", string(debug.Stack()))
			err = fmt.Errorf("event handler panic: %v", value)
		}
	}()
	event, decodeErr := decodeEvent(data)
	if decodeErr != nil {
		return decodeErr
	}
	return handler.HandleResult(ctx, event)
}
func (b *Broker) Stop(ctx context.Context) error {
	for _, consumer := range b.consumers {
		consumer.Drain()
	}
	for _, consumer := range b.consumers {
		select {
		case <-consumer.Closed():
		case <-ctx.Done():
			for _, pending := range b.consumers {
				pending.Stop()
			}
			return ctx.Err()
		}
	}
	return nil
}
func (b *Broker) Close() { b.nc.Close() }

func (b *Broker) extendDelivery(handleCtx context.Context, msg jetstream.Msg) <-chan struct{} {
	interval := 15 * time.Second
	if os.Getenv("CP_TEST_DROP_ACK") == "true" {
		interval = time.Second
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-handleCtx.Done():
				return
			case <-ticker.C:
				if err := msg.InProgress(); err != nil {
					b.log.Warn("extend result delivery", "error", err)
				}
			}
		}
	}()
	return done
}
