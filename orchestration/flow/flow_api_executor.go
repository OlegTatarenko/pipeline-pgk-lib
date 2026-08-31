package flow

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/ports"

	"github.com/valyala/fasthttp"

	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration"
	utillogging "github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/utils/logging"
	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/utils/metrics"
	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/utils/recovery"
)

type ResponseError struct {
	Code    int
	Message string
}

// RunAPIFlow TODO пускай будет интерфейс у flowExecutor один
func (e *FlowExecutor) RunAPIFlow(ctx context.Context) error {
	ctx = utillogging.SetParentProcess(ctx, e.mainProcessName)
	if e.mainProcess == nil {
		return errors.New("main process is nil")
	}
	if e.mainProcess.typeName != orchestration.APIProcessName {
		return fmt.Errorf("main process must be of type %s, got %s",
			orchestration.APIProcessName, e.mainProcess.typeName)
	}
	// Запускаем api server в отдельной горутине
	recovery.SafeGoroutine(ctx, func() {
		_, err := e.mainProcess.step.Run(ctx, e)
		if err != nil {
			err = fmt.Errorf("api flow failed: %w", err)
			utillogging.ErrorMessage(ctx, err.Error())
		}
	}, nil)
	return nil
}

// processAPIHandler обрабатывает одно событие через все дочерние api_handler.
func (e *FlowExecutor) processAPIHandler(ctx context.Context, requestCtx *fasthttp.RequestCtx) (output any, handlerNotFound bool, err error) {
	if len(e.mainProcess.children) == 0 {
		return nil, true, nil
	}
	for i, process := range e.mainProcess.children {
		output, err = e.runChildNodes(ctx, process, requestCtx)
		if err == nil {
			break
		}
		var handlerError = new(ports.HandlerError)
		uriMismatch := errors.As(err, &handlerError)
		if !uriMismatch {
			utillogging.DebugMessage(ctx,
				fmt.Sprintf("[process_api_handler] failed to run child node: %v", err))
		}
		// Если обошли все хэндлеры и ни один не подходящий - возвращаем 404
		// И при этом это НЕ логическая ошибка из репозитория, то возвращаем
		// handler not found и 404
		if i == len(e.mainProcess.children)-1 && uriMismatch {
			handlerNotFound = true
			utillogging.DebugMessage(ctx,
				fmt.Sprintf("[process_api_handler] ни один обработчик не принял URI %s, отдаю 404",
					string(requestCtx.Path())))
		}
	}
	return output, handlerNotFound, err
}

// Handler ...
func (e *FlowExecutor) Handler(ctx context.Context) fasthttp.RequestHandler {
	return func(requestCtx *fasthttp.RequestCtx) {
		var (
			status          int
			body            []byte
			err             error
			handlerNotFound bool
			result          any
		)
		path := string(requestCtx.Path())
		if metrics.IsMetricsPath(path) {
			metrics.FastHTTPHandler()(requestCtx)
			return
		}
		result, handlerNotFound, err = e.processAPIHandler(ctx, requestCtx)
		if err == nil && !handlerNotFound {
			body, err = json.Marshal(result)
		}
		var msg string
		switch {
		case handlerNotFound:
			status = fasthttp.StatusNotFound
			msg = "no valid handler found"
		case err != nil:
			var repoError = new(ports.LogicError)
			if errors.As(err, &repoError) {
				status = fasthttp.StatusBadRequest
				msg = repoError.Error()
			} else {
				status = fasthttp.StatusInternalServerError
				msg = "internal server error"
			}
			utillogging.ErrorMessage(ctx,
				fmt.Sprintf("[api]: route: %s: error: %s",
					path, err.Error()))
		default:
			status = fasthttp.StatusOK
		}
		setResponse(requestCtx, status, msg, body)
	}
}

func setResponse(ctx *fasthttp.RequestCtx, status int, msg string, body []byte) {
	ctx.SetStatusCode(status)
	ctx.SetContentType("application/json")
	if len(body) == 0 {
		respErr := ResponseError{
			Code:    status,
			Message: msg,
		}
		body, _ = json.Marshal(respErr)
	}
	ctx.SetBody(body)
}
