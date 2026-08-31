package api

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/valyala/fasthttp"

	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/options"
	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/ports"
	utillogging "github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/utils/logging"
	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/utils/recovery"
)

type APIProcess struct {
	server *fasthttp.Server
	stopFn context.CancelFunc
	wg     sync.WaitGroup
	port   string
}

type flowExecutor interface {
	Handler(ctx context.Context) fasthttp.RequestHandler
}

// Run ...
func (a *APIProcess) Run(ctx context.Context, input any) (any, error) {
	utillogging.DebugMessage(ctx,
		fmt.Sprintf("[start_api] launching api server: parent_process:%s",
			utillogging.GetParentProcess(ctx)))

	// Создаем канал для ошибок
	errChan := make(chan error, 1)
	in, ok := input.(flowExecutor)
	if !ok {
		err := fmt.Errorf("invalid type flow executor, input: %v", input)
		utillogging.ErrorMessage(ctx, fmt.Sprintf("[start_api] parent_process:%s:error: %v",
			utillogging.GetParentProcess(ctx), err))
		return nil, err
	}
	go func() {
		if err := a.Start(ctx, in); err != nil {
			utillogging.ErrorMessage(ctx, fmt.Sprintf("[start_api] parent_process:%s:error: %v",
				utillogging.GetParentProcess(ctx), err))
			errChan <- err
		}
	}()

	// Ждем либо отмены контекста, либо ошибки
	select {
	case <-ctx.Done():
		utillogging.DebugMessage(ctx, "[start_api] context cancelled, shutting down...")
	case err := <-errChan:
		utillogging.ErrorMessage(ctx, fmt.Sprintf("[start_api] parent_process:%s:error: %v",
			utillogging.GetParentProcess(ctx), err))
		return nil, err
	}

	if err := a.Stop(); err != nil {
		utillogging.ErrorMessage(ctx, fmt.Sprintf("[start_api] parent_process:%s:error: %v",
			utillogging.GetParentProcess(ctx), err))
		return nil, err
	}

	return nil, nil
}

// Start ...
func (a *APIProcess) Start(ctx context.Context, executor flowExecutor) (err error) {
	var (
		cancel context.CancelFunc
	)
	ctx, cancel = context.WithCancel(ctx)
	a.stopFn = cancel
	a.wg.Add(1)
	recovery.SafeGoroutine(ctx, func() {
		defer a.wg.Done()
		utillogging.DebugMessage(ctx,
			"[start_api] starting http server")
		a.server.Handler = executor.Handler(ctx)
		err = a.server.ListenAndServe(":" + a.port)
		if err != nil {
			utillogging.ErrorMessage(ctx,
				fmt.Sprintf("[start_api] api is starting: parent_process:%s: error listen and serve: error: %s",
					utillogging.GetParentProcess(ctx), err.Error()))
			return
		}
	}, nil)
	return nil
}

// Stop ...
func (a *APIProcess) Stop() (err error) {
	if a.stopFn != nil {
		a.stopFn()
	}
	a.wg.Wait()
	return nil
}

// NewAPIProcess ...
func NewAPIProcess(ctx context.Context, cfg options.APIConfig) (process ports.Process, err error) {
	var (
		readTimeout, writeTimeout, idleTimeout time.Duration
		requestBodySize, readBufferSize        int
	)
	requestBodySize, err = strconv.Atoi(cfg.MaxRequestBodySize)
	if err != nil {
		return nil, err
	}
	readBufferSize, err = strconv.Atoi(cfg.ReadBufferSize)
	if err != nil {
		return nil, err
	}
	readTimeout, err = time.ParseDuration(cfg.ReadTimeout)
	if err != nil {
		return nil, err
	}
	writeTimeout, err = time.ParseDuration(cfg.WriteTimeout)
	if err != nil {
		return nil, err
	}
	idleTimeout, err = time.ParseDuration(cfg.IdleTimeout)
	if err != nil {
		return nil, err
	}

	return &APIProcess{
		server: &fasthttp.Server{
			MaxRequestBodySize: requestBodySize,
			ReadBufferSize:     readBufferSize,
			ReadTimeout:        readTimeout,
			WriteTimeout:       writeTimeout,
			IdleTimeout:        idleTimeout,
		},
		port: cfg.Port,
	}, nil
}
