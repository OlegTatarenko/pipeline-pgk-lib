package scheduler_test

import (
	"context"
	"testing"
	"time"

	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/components/scheduler"
	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/options"
)

type mockTickRunner struct {
	tickCh chan struct{}
}

func (m *mockTickRunner) OnTick(_ context.Context) error {
	select {
	case m.tickCh <- struct{}{}:
	default:
	}
	return nil
}

func TestProcessRunInvokesTickRunner(t *testing.T) {
	t.Parallel()

	tickCh := make(chan struct{}, 1)
	proc, err := scheduler.NewSchedulerProcess(context.Background(), options.SchedulerConfig{
		Name:     "test_scheduler",
		Interval: "50ms",
	})
	if err != nil {
		t.Fatalf("NewSchedulerProcess: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())

	done := make(chan error, 1)
	go func() {
		_, runErr := proc.Run(ctx, &mockTickRunner{tickCh: tickCh})
		done <- runErr
	}()

	select {
	case <-tickCh:
		// ok
	case <-time.After(2 * time.Second):
		t.Fatal("tick not received within timeout")
	}

	cancel()

	select {
	case err := <-done:
		if err != context.Canceled {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not exit after cancel")
	}
}

func TestSchedulerValidationAndName(t *testing.T) {
	if _, err := scheduler.NewSchedulerProcess(context.Background(), options.SchedulerConfig{Name: "s"}); err == nil {
		t.Fatal("missing interval accepted")
	}
	if _, err := scheduler.NewSchedulerProcess(context.Background(), options.SchedulerConfig{Name: "s", Interval: "bad"}); err == nil {
		t.Fatal("invalid interval accepted")
	}
	proc, err := scheduler.NewSchedulerProcess(context.Background(), options.SchedulerConfig{Name: "s", Interval: "1h"})
	if err != nil {
		t.Fatal(err)
	}
	if proc.(*scheduler.Process).Name() != "s" {
		t.Fatalf("name=%q", proc.(*scheduler.Process).Name())
	}
	if _, err := proc.Run(context.Background(), "bad"); err == nil {
		t.Fatal("invalid runner accepted")
	}
}
