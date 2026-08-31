package apihandler

import (
	"context"
	"fmt"

	"github.com/valyala/fasthttp"

	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/options"
	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/ports"
	utillogging "github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/utils/logging"
)

type APIHandlerProcess struct {
	name       string
	uri        string
	methodType string
}

// Run ...
func (r *APIHandlerProcess) Run(ctx context.Context, input any) (output any, err error) {
	utillogging.DebugMessage(ctx,
		fmt.Sprintf("[api_handler] name:%s run handler",
			r.name))
	requestCtx, ok := input.(*fasthttp.RequestCtx)
	if !ok {
		return nil,
			ports.NewHandlerError(fmt.Sprintf("invalid type request context: %v", input))
	}
	path := string(requestCtx.Path())
	if path != r.uri {
		return nil,
			ports.NewHandlerError(fmt.Sprintf("invalid uri: %v", input))
	}
	method := string(requestCtx.Method())
	if method != r.methodType {
		return nil,
			ports.NewHandlerError(fmt.Sprintf("invalid request methpd type: %v", method))
	}
	utillogging.DebugMessage(ctx,
		fmt.Sprintf("[api_handler] name:%s to proceed with api request",
			r.name))

	return argsToMap(requestCtx.QueryArgs()), nil
}

func argsToMap(args *fasthttp.Args) (argsMap map[string]string) {
	argsMap = make(map[string]string)
	args.All()(func(key, value []byte) bool {
		argsMap[string(key)] = string(value)
		return true
	})
	return argsMap
}

// NewAPIHandlerProcess ...
func NewAPIHandlerProcess(ctx context.Context, config options.APIHandlerConfig) (process ports.Process, err error) {
	return &APIHandlerProcess{
		name:       config.Name,
		uri:        config.URI,
		methodType: config.MethodType,
	}, nil
}
