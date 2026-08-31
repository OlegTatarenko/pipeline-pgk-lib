package flow

import (
	"context"
	"fmt"

	utillogging "github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/utils/logging"
)

// schedulerRunner связывает FlowExecutor с scheduler.TickRunner.
type schedulerRunner struct {
	executor *FlowExecutor
}

// OnTick запускает дочерние узлы пайплайна на тике scheduler'а.
func (r *schedulerRunner) OnTick(ctx context.Context) error {
	trigger := []map[string]any{{}}
	for _, child := range r.executor.mainProcess.children {
		if _, err := r.executor.runChildNodes(ctx, child, trigger); err != nil {
			utillogging.ErrorMessage(ctx, fmt.Sprintf("[scheduler] tick failed: %v", err))
		}
	}
	return nil
}
