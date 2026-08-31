// Package recovery ...
package recovery

import (
	"context"
	"fmt"
	"runtime/debug"

	"github.com/go-kit/log"
	"github.com/go-kit/log/level"

	utillogging "github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/utils/logging"
)

// RecoverFunc функция обработки паники
type RecoverFunc func(ctx context.Context, panicValue any, stack []byte)

// DefaultRecoverFunc ...
func DefaultRecoverFunc(ctx context.Context, panicValue any, stack []byte) {
	logger := utillogging.FromContext(ctx)
	if logger == nil {
		fmt.Printf("PANIC RECOVERED: %v\nStack trace:\n%s\n", panicValue, stack)
		return
	}
	_ = level.Error(*logger).Log(
		"short_message", "panic recovered",
		"panic_value", fmt.Sprintf("%v", panicValue),
		"stack_trace", string(stack),
		"component", "pipeline_orchestration",
	)
}

// SafeExecute ...
func SafeExecute(ctx context.Context, fn func() error, recoverFunc RecoverFunc) (err error) {
	if recoverFunc == nil {
		recoverFunc = DefaultRecoverFunc
	}

	defer func() {
		if r := recover(); r != nil {
			stack := debug.Stack()
			recoverFunc(ctx, r, stack)
			err = fmt.Errorf("panic recovered: %v", r)
		}
	}()

	return fn()
}

// SafeExecuteProcessRun ...
func SafeExecuteProcessRun(ctx context.Context, fn func() (any, error), recoverFunc RecoverFunc) (output any, err error) {
	if recoverFunc == nil {
		recoverFunc = DefaultRecoverFunc
	}

	defer func() {
		if r := recover(); r != nil {
			stack := debug.Stack()
			recoverFunc(ctx, r, stack)
			err = fmt.Errorf("panic recovered: %v", r)
		}
	}()

	return fn()
}

// SafeGoroutine запускает горутину с восстановлением от паники
func SafeGoroutine(ctx context.Context, fn func(), recoverFunc RecoverFunc) {
	if recoverFunc == nil {
		recoverFunc = DefaultRecoverFunc
	}

	go func() {
		defer func() {
			if r := recover(); r != nil {
				stack := debug.Stack()
				recoverFunc(ctx, r, stack)
			}
		}()

		fn()
	}()
}

// GetRecoverFuncWithLogger создает функцию восстановления с прокидыванием logger
func GetRecoverFuncWithLogger(logger log.Logger) RecoverFunc {
	return func(ctx context.Context, panicValue any, stack []byte) {
		_ = level.Error(logger).Log(
			"short_message", "panic recovered in pipeline",
			"panic_value", fmt.Sprintf("%v", panicValue),
			"stack_trace", string(stack),
			"component", "pipeline_orchestration",
		)
	}
}
