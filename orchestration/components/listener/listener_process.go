package listener

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/external/kafka"
	utillogging "github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/utils/logging"

	kafkaclient "github.com/segmentio/kafka-go"

	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/options"
	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/ports"
)

type ListenerProcess struct {
	consumer ports.Consumer
	stopFn   context.CancelFunc
	wg       sync.WaitGroup
}

// Run ...
func (p *ListenerProcess) Run(ctx context.Context, input any) (any, error) {
	utillogging.DebugMessage(ctx,
		fmt.Sprintf("[start_listener] launching listener: parent_process:%s",
			utillogging.GetParentProcess(ctx)))

	// Проверяем, что input является каналом
	channel, ok := input.(chan kafka.Event)
	if !ok {
		return nil, fmt.Errorf("input must be a channel of flow.Event, got %T", input)
	}

	// Создаем канал для ошибок
	errChan := make(chan error, 1)

	go func() {
		if err := p.Start(ctx, channel); err != nil {
			utillogging.ErrorMessage(ctx, fmt.Sprintf("[start_listener] parent_process:%s:error: %v",
				utillogging.GetParentProcess(ctx), err))
			errChan <- err
		}
	}()

	// Ждем либо отмены контекста, либо ошибки
	select {
	case <-ctx.Done():
		utillogging.DebugMessage(ctx, "[start_listener] context cancelled, shutting down...")
	case err := <-errChan:
		utillogging.ErrorMessage(ctx, fmt.Sprintf("[start_listener] listener error: %v", err))
		return nil, err
	}

	if err := p.Stop(); err != nil {
		return nil, err
	}

	return nil, nil
}

// Start ...
func (p *ListenerProcess) Start(ctx context.Context, channel chan kafka.Event) (err error) {
	var (
		cancel context.CancelFunc
	)

	ctx, cancel = context.WithCancel(ctx)
	p.stopFn = cancel
	p.wg.Add(1)

	go func() {
		defer p.wg.Done()
		defer close(channel)
		var goErr error
		for {
			select {
			case <-ctx.Done():
				return
			default:
			}
			var (
				payload []byte
				commit  func() error
			)
			payload, commit, goErr = p.consumer.FetchMessage(ctx)
			if goErr != nil {
				utillogging.DebugMessage(ctx,
					fmt.Sprintf("[start_listener] parent_process:%s:failed to fetch message:%v",
						utillogging.GetParentProcess(ctx), goErr))
				continue
			}
			select {
			case <-ctx.Done():
				// контекст завершён — не пишем в канал
				return
			case channel <- kafka.Event{
				EventBytes: payload,
				Commit:     commit,
				InputTopic: p.consumer.GetTopic(),
			}:
				// запись успешна
			}
		}
	}()

	return nil
}

// Stop ...
func (p *ListenerProcess) Stop() (err error) {
	if p.stopFn != nil {
		p.stopFn()
	}
	p.wg.Wait()
	return nil
}

// NewListenerProcess фабрика для слушателя
func NewListenerProcess(ctx context.Context, cfg options.ListenerConfig) (process ports.Process, err error) {
	utillogging.DebugMessage(ctx, fmt.Sprintf("[new_listener_process] %v", cfg))
	startOffset := kafkaclient.FirstOffset
	if cfg.StartOffset != nil {
		startOffset, err = parseStartOffset(*cfg.StartOffset)
		if err != nil {
			return nil, err
		}
	}
	reader := kafkaclient.NewReader(kafkaclient.ReaderConfig{
		Brokers:     cfg.Brokers,
		Topic:       cfg.Topic,
		GroupID:     cfg.GroupID,
		MinBytes:    10e3,
		MaxBytes:    10e6,
		MaxWait:     time.Second,
		StartOffset: startOffset,
	})

	consumer := kafka.NewConsumer(reader)

	utillogging.DebugMessage(ctx,
		fmt.Sprintf("[new listener_process] Ended registering listener for topic:%s:reader_config:%v",
			cfg.Topic, reader.Config()))

	return &ListenerProcess{
		consumer: consumer,
		stopFn:   nil,
		wg:       sync.WaitGroup{},
	}, nil
}

func parseStartOffset(value string) (int64, error) {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "earliest":
		return kafkaclient.FirstOffset, nil
	case "latest":
		return kafkaclient.LastOffset, nil
	default:
		return 0, fmt.Errorf("unsupported listener start_offset:%s, use earliest or latest", value)
	}
}
