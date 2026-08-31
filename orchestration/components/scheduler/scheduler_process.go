package scheduler

import (
	"context"
	"fmt"
	"time"

	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/options"
	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/ports"
	utillogging "github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/utils/logging"
)

// TickRunner запускает дочерние шаги пайплайна на каждом тике scheduler'а.
type TickRunner interface {
	OnTick(ctx context.Context) error
}

// Process периодически запускает дочерний flow пайплайна.
type Process struct {
	name     string
	interval time.Duration
}

// Name возвращает имя scheduler-процесса.
func (p *Process) Name() string {
	return p.name
}

// Run запускает цикл scheduler'а по ticker.
func (p *Process) Run(ctx context.Context, input any) (any, error) {
	runner, ok := input.(TickRunner)
	if !ok {
		return nil, fmt.Errorf("scheduler %s: invalid tick runner type %T", p.name, input)
	}

	ticker := time.NewTicker(p.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-ticker.C:
			if err := runner.OnTick(ctx); err != nil {
				utillogging.ErrorMessage(ctx, fmt.Sprintf("[scheduler:%s] tick failed: %v", p.name, err))
			}
		}
	}
}

// NewSchedulerProcess ...
func NewSchedulerProcess(_ context.Context, cfg options.SchedulerConfig) (ports.Process, error) {
	if cfg.Interval == "" {
		return nil, fmt.Errorf("scheduler %s: interval is required", cfg.Name)
	}
	interval, err := time.ParseDuration(cfg.Interval)
	if err != nil {
		return nil, fmt.Errorf("scheduler %s: invalid interval: %w", cfg.Name, err)
	}
	return &Process{
		name:     cfg.Name,
		interval: interval,
	}, nil
}
