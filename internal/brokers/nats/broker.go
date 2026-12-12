package nats

import (
	"context"
	"encoding/json"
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
	_, err = js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{Name: stream, Subjects: []string{prefix + ".>"}, Retention: jetstream.WorkQueuePolicy, Storage: jetstream.FileStorage, Duplicates: 10 * time.Minute})
	if err != nil {
		nc.Close()
		return nil, err
	}
	return &Broker{nc: nc, js: js, stream: stream, prefix: prefix, log: log}, nil
}
func (b *Broker) PublishTask(ctx context.Context, subject string, value *models.Task) error {
	data, err := marshalTask(subject, b.prefix, value)
	if err != nil {
		return err
	}
	_, err = b.js.Publish(ctx, subject, data, jetstream.WithMsgID(value.ID))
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
	routes := []struct {
		durable string
		suffix  string
		version int
	}{
		{durable: "control-plane-cashflow", suffix: ".cashflow.events"},
		{durable: "control-plane-cashflow-v2", suffix: ".cashflow.v2.events", version: models.ContractV2},
		{durable: "control-plane-cashflow-v3", suffix: ".cashflow.v3.events", version: wireV3},
	}
	ackWait := time.Minute
	if os.Getenv("CP_TEST_DROP_ACK") == "true" {
		ackWait = 3 * time.Second
	}
	for _, route := range routes {
		consumer, err := b.js.CreateOrUpdateConsumer(ctx, b.stream, jetstream.ConsumerConfig{
			Durable: route.durable, FilterSubject: b.prefix + route.suffix,
			AckPolicy: jetstream.AckExplicitPolicy, MaxDeliver: -1, AckWait: ackWait, MaxAckPending: 32,
		})
		if err != nil {
			return err
		}
		consumption, err := consumer.Consume(func(msg jetstream.Msg) {
			b.handleMessage(consumerCtx, handler, route.version, msg)
		})
		if err != nil {
			return err
		}
		b.consumers = append(b.consumers, consumption)
	}
	return nil
}
func (b *Broker) handleMessage(consumerCtx context.Context, handler EventHandler, version int, msg jetstream.Msg) {
	handleCtx, cancel := context.WithTimeout(consumerCtx, 30*time.Second)
	defer cancel()
	routeErr := b.route(handleCtx, handler, version, msg.Data())
	var settle error
	switch {
	case errors.Is(routeErr, models.ErrInvalid):
		settle = msg.Term()
	case routeErr != nil:
		settle = msg.NakWithDelay(2 * time.Second)
	default:
		if version == models.ContractV2 && os.Getenv("CP_TEST_DROP_ACK") == "true" {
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
func (b *Broker) route(ctx context.Context, handler EventHandler, version int, data []byte) (err error) {
	defer func() {
		if value := recover(); value != nil {
			b.log.Error("event handler panic", "panic", value, "stack", string(debug.Stack()))
			err = fmt.Errorf("event handler panic: %v", value)
		}
	}()
	if version == wireV3 {
		event, decodeErr := decodeEvent(data)
		if decodeErr != nil {
			return decodeErr
		}
		return handler.HandleResult(ctx, event)
	}
	var result events.Result
	if err := json.Unmarshal(data, &result); err != nil {
		return fmt.Errorf("%w: malformed event JSON", models.ErrInvalid)
	}
	if result.ContractVersion != version {
		return fmt.Errorf("%w: result contract_version differs from subject", models.ErrInvalid)
	}
	return handler.HandleResult(ctx, &result)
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
