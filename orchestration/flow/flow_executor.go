package flow

import (
	"context"
	"errors"
	"fmt"
	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/external/postgres"
	"sync"

	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration"
	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/external/kafka"
	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/ports"
	utillogging "github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/utils/logging"
	utilsuow "github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/utils/uow"
)

// FlowExecutor отвечает за выполнение процессов
type FlowExecutor struct {
	mainProcessName string
	mainProcess     *ProcessNode
	dlq             ports.DLQ
	onChildError    func(parentName, childName string)
}

// NewFlowExecutor ...
func NewFlowExecutor(mainProcessName string, mainProcess *ProcessNode) *FlowExecutor {
	return &FlowExecutor{
		mainProcessName: mainProcessName,
		mainProcess:     mainProcess,
	}
}

// WithDLQ ...
func (e *FlowExecutor) WithDLQ(dlq ports.DLQ) {
	e.dlq = dlq
}

// WithOnChildError задаёт опциональный хук при ошибке дочернего узла.
func (e *FlowExecutor) WithOnChildError(fn func(parentName, childName string)) {
	e.onChildError = fn
}

// RunListenerFlow TODO пускай будет интерфейс у flowExecutor один
// RunListenerFlow ...
func (e *FlowExecutor) RunListenerFlow(ctx context.Context, bufferSize int) error {
	ctx = utillogging.SetParentProcess(ctx, e.mainProcessName)

	if e.mainProcess == nil {
		return errors.New("main process is nil")
	}

	if e.mainProcess.typeName != orchestration.ListenerProcessName {
		return fmt.Errorf("main process must be of type %s, got %s",
			orchestration.ListenerProcessName, e.mainProcess.typeName)
	}

	eventsChan := make(chan kafka.Event, bufferSize)

	// Запускаем listener в отдельной горутине
	var wg sync.WaitGroup
	var listenerErr error
	var mu sync.Mutex // Защищаем listenerErr от race condition

	wg.Add(1)
	go func() {
		defer wg.Done()
		_, err := e.mainProcess.step.Run(ctx, eventsChan)
		if err != nil {
			mu.Lock()
			listenerErr = fmt.Errorf("listener failed: %w", err)
			mu.Unlock()
			utillogging.ErrorMessage(ctx, fmt.Sprintf("listener error: %v", err))
		}
	}()

	// Обрабатываем события с проверкой контекста
	for {
		select {
		case <-ctx.Done():
			utillogging.DebugMessage(ctx, "context cancelled, stopping event processing")
			// Ждем завершения listener'а перед выходом
			wg.Wait()
			return ctx.Err()
		case event, ok := <-eventsChan:
			if !ok {
				// Канал закрыт, listener завершился
				utillogging.DebugMessage(ctx, "events channel closed, listener finished")
				// Ждем завершения listener'а
				wg.Wait()

				// Проверяем ошибки listener'а
				mu.Lock()
				err := listenerErr
				mu.Unlock()

				if err != nil {
					return err
				}
				return nil
			}

			processed, err := e.processEvent(ctx, event.InputTopic, event.EventBytes)
			if err != nil {
				utillogging.ErrorMessage(ctx, fmt.Sprintf("failed to process event: %v", err))
				continue
			}

			if processed {
				if err := event.Commit(); err != nil {
					utillogging.ErrorMessage(ctx,
						fmt.Sprintf("[%s]failed to commit event: %v",
							orchestration.ListenerProcessName, err))
				} else {
					utillogging.DebugMessage(ctx,
						fmt.Sprintf("[%s] event successfully processed and committed",
							orchestration.ListenerProcessName))
				}
			} else {
				utillogging.DebugMessage(ctx,
					fmt.Sprintf("[%s] event was not processed by any handler",
						orchestration.ListenerProcessName))
				if err := event.Commit(); err != nil {
					utillogging.ErrorMessage(ctx,
						fmt.Sprintf("[%s] failed to commit unprocessed event: %v",
							orchestration.ListenerProcessName, err))
				}
			}
		}
	}
}

// processEvent обрабатывает одно событие через все дочерние процессы
func (e *FlowExecutor) processEvent(ctx context.Context, inputTopic string, eventData []byte) (bool, error) {
	processed := false
	handlerName := "no_valid_handler"
	for _, handler := range e.mainProcess.children {
		output, err := e.runChildNodes(ctx, handler, eventData)
		if err != nil {
			utillogging.ErrorMessage(ctx, err.Error())
			if e.dlq != nil {
				if n, ok := handler.step.(ports.Namer); ok {
					handlerName = n.Name()
				}
				if dlqErr := e.dlq.Push(ctx, inputTopic, handlerName, eventData, err.Error()); dlqErr != nil {
					utillogging.ErrorMessage(ctx, fmt.Sprintf("failed to write message to DLQ:err:%s", dlqErr.Error()))
				} else {
					utillogging.DebugMessage(ctx, fmt.Sprintf("message written to DLQ:handler:%s", handlerName))
				}
			}
			continue
		}
		if output != nil {
			processed = true
		}
	}
	return processed, nil
}

// runChildNodes рекурсивно выполняет дочерние узлы
func (e *FlowExecutor) runChildNodes(ctx context.Context, nodeToRun *ProcessNode, input any) (output any, err error) {
	var (
		finalOutput any
		ok          bool
		uow         ports.UnitOfWork
		executor    ports.DBExecutor
	)
	if nodeToRun == nil {
		return nil, errors.New("node is nil")
	}
	// Health-пробы намеренно не оборачиваем транзакцией: они не ходят в БД через
	// UnitOfWork, а зависимость от неё делает liveness зависимым от доступности БД
	skipTrx := nodeToRun.typeName == orchestration.HealthHandlerProcessName

	// Так как не знаем структуру вложенности, то оборачиваем транзакцией все процессы
	_, ok = utilsuow.UOWFromContext(ctx)
	if !ok && !skipTrx {
		executor, err = postgres.PGFromContext(ctx)
		if err != nil {
			utillogging.ErrorMessage(ctx,
				fmt.Sprintf("[%s] executor not found in ctx: %s",
					nodeToRun.typeName,
					err.Error()))
			return
		}
		uow, err = executor.Begin(ctx)
		if err != nil {
			utillogging.DebugMessage(ctx,
				fmt.Sprintf("[%s] trx begin has failed due to: %v",
					nodeToRun.typeName,
					err))
			return
		}
		ctx = utilsuow.WithUOW(ctx, uow)

		defer func() {
			var txErr error
			if err != nil {
				utillogging.DebugMessage(ctx,
					fmt.Sprintf("[%s] trx rollback due to the error: %v",
						nodeToRun.typeName,
						err))
				txErr = uow.Rollback(ctx)
			} else {
				txErr = uow.Commit(ctx)
			}
			if txErr != nil {
				utillogging.ErrorMessage(ctx,
					fmt.Sprintf("[%s] transaction rollback failed: %s",
						nodeToRun.step, txErr))
			}
		}()
	}
	stepOutput, err := e.runNode(ctx, nodeToRun, input)
	if err != nil {
		return nil, fmt.Errorf("failed to run node %s: %w", nodeToRun.typeName, err)
	}

	// Проверяем, нужно ли пропустить выполнение дочерних узлов
	if e.shouldSkipChildren(nodeToRun, stepOutput) {
		return stepOutput, nil
	}

	// Выполняем дочерние процессы
	// var finalOutput = input

	// Пока добавил условия для валидатора, не зависимо от его результата,
	// мы не переписываем входные данные, а передаем их дальше
	if _, ok := stepOutput.(bool); ok {
		stepOutput = input
	}
	// Если процесс последний в цепочке,
	// то результат - это результат предыдущего шага
	if len(nodeToRun.children) == 0 {
		finalOutput = stepOutput
	}
	for _, child := range nodeToRun.children {
		childOutput, err := e.runChildNodes(ctx, child, stepOutput)
		if err != nil {
			if e.onChildError != nil {
				e.onChildError(nodeToRun.name, child.name)
			}
			return nil, err
		}
		if childOutput != nil {
			finalOutput = childOutput
		}
	}

	return finalOutput, nil
}

// RunSchedulerFlow делегирует цикл scheduler'а в Process.Run.
func (e *FlowExecutor) RunSchedulerFlow(ctx context.Context) error {
	ctx = utillogging.SetParentProcess(ctx, e.mainProcessName)
	if e.mainProcess == nil {
		return errors.New("main process is nil")
	}
	if e.mainProcess.typeName != orchestration.SchedulerProcessName {
		return fmt.Errorf("main process must be of type %s, got %s",
			orchestration.SchedulerProcessName, e.mainProcess.typeName)
	}
	_, err := e.mainProcess.step.Run(ctx, &schedulerRunner{executor: e})
	return err
}

// runNode выполняет один узел
func (*FlowExecutor) runNode(ctx context.Context, nodeToRun *ProcessNode, input any) (any, error) {
	if nodeToRun.step == nil {
		return nil, fmt.Errorf("process step is nil for type %s", nodeToRun.typeName)
	}
	return nodeToRun.step.Run(ctx, input)
}

// shouldSkipChildren определяет, нужно ли пропустить выполнение дочерних узлов
func (*FlowExecutor) shouldSkipChildren(node *ProcessNode, output any) bool {
	switch node.typeName {
	case orchestration.HandlerProcessName:
		// Handler пропускает дочерние узлы, если вернул nil
		return output == nil // TODO предлагаю ориентироваться только на err
	case orchestration.ValidationProcessName:
		// Validation пропускает дочерние узлы, если валидация не прошла
		if result, ok := output.(bool); ok {
			return !result
		}
		return true
	default:
		return false
	}
}
