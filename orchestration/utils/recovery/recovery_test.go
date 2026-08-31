package recovery

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/go-kit/log"

	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/utils/logging"
)

func TestSafeExecutePaths(t *testing.T) {
	sentinel := errors.New("failed")
	if err := SafeExecute(context.Background(), func() error { return sentinel }, nil); !errors.Is(err, sentinel) {
		t.Fatalf("err=%v", err)
	}

	var panicValue any
	err := SafeExecute(context.Background(), func() error {
		panic("boom")
	}, func(_ context.Context, value any, stack []byte) {
		panicValue = value
		if len(stack) == 0 {
			t.Error("empty stack")
		}
	})
	if panicValue != "boom" || err == nil || !strings.Contains(err.Error(), "boom") {
		t.Fatalf("panic=%#v err=%v", panicValue, err)
	}
}

func TestSafeExecuteProcessRun(t *testing.T) {
	got, err := SafeExecuteProcessRun(context.Background(), func() (any, error) { return 42, nil }, nil)
	if err != nil || got != 42 {
		t.Fatalf("got=%#v err=%v", got, err)
	}
	got, err = SafeExecuteProcessRun(context.Background(), func() (any, error) {
		panic("broken")
	}, func(context.Context, any, []byte) {})
	if got != nil || err == nil {
		t.Fatalf("got=%#v err=%v", got, err)
	}
}

func TestSafeGoroutineRecoversDeterministically(t *testing.T) {
	recovered := make(chan any, 1)
	SafeGoroutine(context.Background(), func() { panic("async") }, func(_ context.Context, value any, _ []byte) {
		recovered <- value
	})
	if got := <-recovered; got != "async" {
		t.Fatalf("got=%#v", got)
	}
}

func TestRecoverFuncWithLogger(t *testing.T) {
	var buf bytes.Buffer
	fn := GetRecoverFuncWithLogger(log.NewLogfmtLogger(&buf))
	fn(context.Background(), "boom", []byte("stack"))
	text := buf.String()
	if !strings.Contains(text, "boom") || !strings.Contains(text, "stack") {
		t.Fatalf("log=%q", text)
	}
}

func TestDefaultRecoverFuncUsesContextLogger(t *testing.T) {
	var buf bytes.Buffer
	logger := log.NewLogfmtLogger(&buf)
	ctx := logging.WithLogger(context.Background(), logger)
	DefaultRecoverFunc(ctx, "boom", []byte("stack"))
	if !strings.Contains(buf.String(), "boom") || !strings.Contains(buf.String(), "stack") {
		t.Fatalf("log=%q", buf.String())
	}
}
