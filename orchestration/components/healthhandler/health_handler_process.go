package healthhandler

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/valyala/fasthttp"

	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/options"
	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/ports"
	utillogging "github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/utils/logging"
)

type HealthHandlerProcess struct {
	name      string
	uri       string
	checkType string
	checker   ports.Checker
}

type HealthResponse struct {
	Status string `json:"status"`
	Error  string `json:"error,omitempty"`
}

func (h *HealthHandlerProcess) Run(ctx context.Context, input any) (output any, err error) {
	utillogging.DebugMessage(ctx,
		fmt.Sprintf("[health_handler] name:%s run handler", h.name))

	requestCtx, ok := input.(*fasthttp.RequestCtx)
	if !ok {
		return nil,
			ports.NewLogicError(fmt.Sprintf("invalid type request context: %v", input))
	}

	path := string(requestCtx.Path())
	if path != h.uri {
		return nil,
			ports.NewHandlerError(fmt.Sprintf("invalid uri: expected %s, got %s", h.uri, path))
	}

	utillogging.DebugMessage(ctx,
		fmt.Sprintf("[health_handler] name:%s performing %s check", h.name, h.checkType))

	// Выполняем проверку
	var isHealthy bool
	switch h.checkType {
	case "liveness":
		isHealthy = h.checker.CheckLive()
	case "readiness":
		isHealthy = h.checker.CheckReady(ctx)
	default:
		return nil, fmt.Errorf("unknown check type: %s", h.checkType)
	}

	// Формируем ответ
	response := HealthResponse{
		Status: "ok",
	}

	if !isHealthy {
		requestCtx.SetStatusCode(fasthttp.StatusServiceUnavailable)
		response.Status = "failed"
		if h.checkType == "readiness" {
			response.Error = "service not ready"
		} else {
			response.Error = "service not healthy"
		}
		return response, nil
	}

	return response, nil
}

// MarshalJSON нужен для корректного сериализации ответа
func (r HealthResponse) MarshalJSON() ([]byte, error) {
	type Alias HealthResponse
	return json.Marshal(&struct {
		*Alias
	}{
		Alias: (*Alias)(&r),
	})
}

func NewHealthHandlerProcess(ctx context.Context, config options.HealthHandlerConfig, checker ports.Checker) (process ports.Process, err error) {
	if checker == nil {
		return nil, fmt.Errorf("checker is required for healthHandler")
	}
	return &HealthHandlerProcess{
		name:      config.Name,
		uri:       config.URI,
		checkType: config.CheckType,
		checker:   checker,
	}, nil
}
