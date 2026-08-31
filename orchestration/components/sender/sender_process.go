package sender

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration"
	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/utils/dispatcher"
	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/utils/producer"
	"time"

	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/external/kafka"
	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/options"
	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/ports"
	utillogging "github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/utils/logging"

	kafkaclient "github.com/segmentio/kafka-go"
)

type Sender struct {
	producer ports.Producer
	name     string
	topic    string

	Multiple  *bool
	Locked    bool
	LockTime  *time.Duration
	configMap map[string]any
}

// Run ...
func (s *Sender) Run(ctx context.Context, input any) (any, error) {
	var err error
	if input == nil {
		return nil, errors.New("input is nil")
	}
	if manyInput, ok := input.([]map[string]any); ok && len(manyInput) > 0 {
		for _, value := range manyInput {
			err = s.send(ctx, value)
			if err != nil {
				return nil, err
			}
		}
		return true, nil
	}
	if s.Multiple != nil {
		if splitRaw, ok := s.configMap["split_by"]; ok {
			splitFields, ok := splitRaw.([]string)
			if !ok {
				return nil, errors.New("split_by must be []string")
			}

			inputMap, ok := input.(map[string]any)
			if !ok {
				return nil, errors.New("input must be map[string]interface{}")
			}

			splitted, err := splitByFields(inputMap, splitFields)
			if err != nil {
				return nil, err
			}

			for _, msg := range splitted {
				if err := s.send(ctx, msg); err != nil {
					return nil, err
				}
			}
			return true, nil
		}
	}
	err = s.send(ctx, input)
	if err != nil {
		return nil, err
	}
	return true, nil
}

func splitByFields(input map[string]any, fields []string) ([]map[string]any, error) {
	if len(fields) == 0 {
		return nil, errors.New("no fields to split")
	}

	arrays := make([][]interface{}, len(fields))

	var length int

	for i, field := range fields {
		raw, ok := input[field]
		if !ok {
			return nil, fmt.Errorf("field %s not found", field)
		}

		var arr []any
		switch v := raw.(type) {
		case []any:
			arr = v
		default:
			// одиночный объект -> массив из одного элемента
			arr = []any{v}
		}

		if i == 0 {
			length = len(arr)
		} else if len(arr) != length {
			return nil, fmt.Errorf(
				"arrays must have same length: field=%s expected=%d actual=%d",
				field,
				length,
				len(arr),
			)
		}

		arrays[i] = arr
	}

	result := make([]map[string]interface{}, 0, length)

	for i := 0; i < length; i++ {
		newMap := make(map[string]interface{}, len(input))
		for k, v := range input {
			newMap[k] = v
		}

		for j, field := range fields {
			newMap[field] = arrays[j][i]
		}

		result = append(result, newMap)
	}

	return result, nil
}

func (s *Sender) send(ctx context.Context, input any) error {
	data, err := json.Marshal(input)
	if err != nil {
		return fmt.Errorf("marshal error: %w", err)
	}
	ctx = producer.WithProducerSettings(ctx,
		producer.ProducerSettings{
			TopicName: s.topic,
			Locked:    s.Locked,
			LockTime:  s.LockTime,
		},
	)
	err = s.producer.PushMessage(ctx, data)
	if err != nil {
		return fmt.Errorf("failed to push message: %w", err)
	}
	utillogging.DebugMessage(ctx, fmt.Sprintf("[sender] finished process:message type:%T:sent to topic:%s", data, s.topic))
	return nil
}

// NewSender ...
func NewSender(ctx context.Context, config options.SenderConfig) (ports.Process, error) {
	var (
		s   = new(Sender)
		oP  ports.OutboxProducer
		lT  time.Duration
		err error
	)
	utillogging.DebugMessage(ctx,
		fmt.Sprintf("[new_sender process] init sender config:%v", config))
	writer := &kafkaclient.Writer{
		Addr:     kafkaclient.TCP(config.Brokers...),
		Topic:    config.Topic,
		Balancer: &kafkaclient.LeastBytes{},
	}
	prd := kafka.NewProducer(writer)
	if config.Multiple != nil {
		s.Multiple = config.Multiple
	}
	s.configMap = make(map[string]interface{})
	if config.SplitBy != nil {
		s.configMap["split_by"] = config.SplitBy
	}
	s.producer = prd
	if outboxProducer, ok := dispatcher.OutboxFromContext(ctx); ok {
		s.producer = outboxProducer
		oP, ok = outboxProducer.(ports.OutboxProducer)
		if !ok {
			return nil,
				fmt.Errorf("[%s] sender to topic %s can't be added to outbox producer",
					orchestration.SenderProcessName,
					config.Topic,
				)
		}
		if oP == nil {
			return nil,
				fmt.Errorf("[%s] outbox dispatcher is nill, producer can't be added",
					orchestration.SenderProcessName)
		}
		oP.AddProducer(ctx, config.Topic, prd)
	}
	s.name = config.Name
	s.topic = config.Topic
	if config.Locked {
		s.Locked = true
	}
	if config.LockTime != nil {
		lT, err = time.ParseDuration(*config.LockTime)
		if err != nil {
			utillogging.ErrorMessage(ctx,
				fmt.Sprintf("[%s] %s can't parse lock time:%v put zero lock time",
					orchestration.SenderProcessName,
					config.Name,
					err,
				))
		} else {
			s.LockTime = &lT
		}
	}
	return s, nil
}
