package flow

import (
	"context"
	"errors"
	"fmt"

	utillogging "github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/utils/logging"
)

// FlowDirector управляет выполнением flow процессов
type FlowDirector struct {
	builder  *FlowBuilder
	executor *FlowExecutor
}

// NewFlowDirector создает новый FlowDirector
func NewFlowDirector(ctx context.Context, builder FlowBuilder, mainProcessName string, config map[string]interface{}) (director FlowDirector, err error) {
	director.builder = &builder
	// Строим дерево процессов
	mainProcess, buildErr := director.builder.BuildProcessTree(ctx, config)
	if buildErr != nil {
		err = fmt.Errorf("failed to build process tree: %w", buildErr)
		return
	}
	// Валидируем дерево
	if err = director.builder.ValidateProcessTree(mainProcess); err != nil {
		err = fmt.Errorf("invalid process tree: %w", err)
		return
	}
	// Создаем executor
	director.executor = NewFlowExecutor(mainProcessName, mainProcess)
	if builder.processBuilder.dlq != nil {
		director.executor.WithDLQ(builder.processBuilder.dlq)
	}
	if builder.onChildError != nil {
		director.executor.WithOnChildError(builder.onChildError)
	}
	utillogging.DebugMessage(ctx, fmt.Sprintf("[flow_director] successfully created director for process: %s", mainProcessName))
	return director, nil
}

// RunListenerFlow выполняет listener flow
func (d *FlowDirector) RunListenerFlow(ctx context.Context, bufferSize int) error {
	if d.executor == nil {
		return errors.New("executor is not initialized")
	}
	return d.executor.RunListenerFlow(ctx, bufferSize)
}

// GetMainProcessName возвращает имя главного процесса
func (d *FlowDirector) GetMainProcessName() string {
	if d.executor == nil {
		return ""
	}
	return d.executor.mainProcessName
}

// Validate проверяет корректность директора
func (d *FlowDirector) Validate() error {
	if d.builder == nil {
		return errors.New("builder is nil")
	}
	if d.executor == nil {
		return errors.New("executor is nil")
	}
	if d.executor.mainProcess == nil {
		return errors.New("main process is nil")
	}
	return nil
}

// RunSchedulerFlow выполняет scheduler flow
func (d *FlowDirector) RunSchedulerFlow(ctx context.Context) error {
	if d.executor == nil {
		return errors.New("executor is not initialized")
	}
	return d.executor.RunSchedulerFlow(ctx)
}

// RunAPIFlow выполняет api flow
func (d *FlowDirector) RunAPIFlow(ctx context.Context) error {
	if d.executor == nil {
		return errors.New("executor is not initialized")
	}
	return d.executor.RunAPIFlow(ctx)
}
