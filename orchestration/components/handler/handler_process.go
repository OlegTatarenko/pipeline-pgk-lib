package handler

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"

	"github.com/tidwall/gjson"

	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/options"
	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/ports"
	utillogging "github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/utils/logging"
)

type HandlerProcess struct {
	name          string
	event         string
	shopIDs       map[int64]struct{}
	modelInstance any
}

// Name ...
func (h *HandlerProcess) Name() string {
	return h.name
}

// Run ...
func (h *HandlerProcess) Run(ctx context.Context, input any) (output any, err error) {
	eventData := input.([]byte)
	utillogging.DebugMessage(ctx,
		fmt.Sprintf("[handler] name:%s to proceed with the message",
			h.name))
	shopId := gjson.GetBytes(eventData, "shop_id").Int()
	if _, exist := h.shopIDs[shopId]; !exist {
		utillogging.DebugMessage(ctx,
			fmt.Sprintf("[handler] name:%s skipped the message, unpsupported shop_id:%d",
				h.name, shopId))
		return nil, nil
	}
	if gjson.GetBytes(eventData, "event").String() != h.event {
		utillogging.DebugMessage(ctx,
			fmt.Sprintf("[handler] name:%s skipped the message",
				h.name))
		return nil, nil
	}
	h.modelInstance = reflect.New(reflect.TypeOf(h.modelInstance).Elem()).Interface()
	if err = json.Unmarshal(eventData, h.modelInstance); err != nil {
		return nil, fmt.Errorf("failed to unmarshal event into model: %w", err)
	}
	return h.modelInstance, nil
}

// NewHandlerProcess ...
func NewHandlerProcess(ctx context.Context, config options.HandlerConfig) (process ports.Process, err error) {
	if len(config.ShopIDs) == 0 {
		return nil, fmt.Errorf("at least one shop_id is required:handler_name:%s",
			config.ModelName)
	}
	handler := &HandlerProcess{
		name:          config.Name,
		event:         config.Event,
		modelInstance: reflect.New(config.Model).Interface(),
		shopIDs:       make(map[int64]struct{}, len(config.ShopIDs)),
	}
	for _, shopId := range config.ShopIDs {
		handler.shopIDs[shopId] = struct{}{}
	}
	return handler, nil
}
