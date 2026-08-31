package logging

import (
	"context"
	"runtime"
	"strings"

	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
)

type loggerKey string
type parentProcess string

const (
	loggerKeyValue   loggerKey     = "logger"
	parentProcessKey parentProcess = "parentProcess"
)

// GetStack функция для раскрутки стека вызовов
func GetStack() string {
	b := make([]byte, 2048) // adjust buffer size to be larger than expected stack
	n := runtime.Stack(b, false)
	r := string(b[:n])
	return strings.ReplaceAll(r, "\n", "; ")
}

// WithLogger ...
func WithLogger(ctx context.Context, logger log.Logger) context.Context {
	return context.WithValue(ctx, loggerKeyValue, logger)
}

// FromContext ...
func FromContext(ctx context.Context) *log.Logger {
	if logger, ok := ctx.Value(loggerKeyValue).(log.Logger); ok {
		return &logger
	}
	return nil
}

// DebugMessage ...
func DebugMessage(ctx context.Context, msg string) {
	logger := FromContext(ctx)
	if logger != nil {
		_ = level.Debug(*logger).Log("debug_message", msg)
	}
}

// ErrorMessage ...
func ErrorMessage(ctx context.Context, msg string) {
	logger := FromContext(ctx)
	if logger != nil {
		_ = level.Error(*logger).Log("error_message", msg)
	}
}

// SetParentProcess ...
func SetParentProcess(ctx context.Context, name string) context.Context {
	return context.WithValue(ctx, parentProcessKey, name)
}

// GetParentProcess ...
func GetParentProcess(ctx context.Context) string {
	if pProcessName, ok := ctx.Value(parentProcessKey).(string); ok {
		return pProcessName
	}
	return "not_found"
}
