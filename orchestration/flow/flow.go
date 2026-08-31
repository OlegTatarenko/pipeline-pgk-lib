package flow

import (
	"context"
	"fmt"
	"sync"

	utillogging "github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/utils/logging"
)

type Process struct {
	Name        string                 `yaml:"name" json:"name"`
	Type        string                 `yaml:"type" json:"type"`
	NextProcess map[string]interface{} `yaml:"next_process" json:"next_process"`
	Config      map[string]interface{} `yaml:"options" json:"options"`
}

type Config struct {
	Name      string             `yaml:"name"`
	Processes map[string]Process `yaml:"processes"`
}

// Run ...
func Run(ctx context.Context, config Config, builder FlowBuilder) error {
	// Канал для передачи ошибок от горутин
	var wg sync.WaitGroup
	errChan := make(chan error, len(config.Processes))
	// Проходимся по верхним процессам (listener, scheduler)
	for _, process := range config.Processes {
		wg.Add(1)
		go func(process Process) {
			defer wg.Done()

			utillogging.DebugMessage(ctx, fmt.Sprintf("[flow] running process: %s (%s)", process.Name, process.Type))

			director, err := NewFlowDirector(ctx, builder, process.Name, process.Config)
			if err != nil {
				utillogging.ErrorMessage(ctx, fmt.Sprintf("failed to create director for process %s: %v", process.Name, err))
				errChan <- fmt.Errorf("failed to create director for process %s: %w", process.Name, err)
				return
			}

			// Проверяем что директор можно запускать
			if err = director.Validate(); err != nil {
				utillogging.ErrorMessage(ctx, fmt.Sprintf("invalid director for process %s: %v", process.Name, err))
				errChan <- fmt.Errorf("invalid director for process %s: %w", process.Name, err)
				return
			}

			// Запускаем flow в горутине
			utillogging.DebugMessage(ctx, fmt.Sprintf("[flow] starting listener flow for process: %s", process.Name))
			switch process.Type {
			case "api":
				utillogging.DebugMessage(ctx, fmt.Sprintf("[flow] starting api server flow for process: %s", process.Name))
				if err = director.RunAPIFlow(ctx); err != nil {
					utillogging.ErrorMessage(ctx, fmt.Sprintf("failed to run api server flow for process %s: %v", process.Name, err))
					errChan <- fmt.Errorf("failed to run api server flow for process %s: %w", process.Name, err)
					return
				}
			case "listener":
				if err = director.RunListenerFlow(ctx, 10); err != nil {
					utillogging.ErrorMessage(ctx, fmt.Sprintf("[flow] failed to run flow for process %s: %v", process.Name, err))
					errChan <- fmt.Errorf("failed to run flow for process %s: %w", process.Name, err)
					return
				}
			case "scheduler":
				if err = director.RunSchedulerFlow(ctx); err != nil {
					utillogging.ErrorMessage(ctx, fmt.Sprintf("[flow] failed to run scheduler for process %s: %v", process.Name, err))
					errChan <- fmt.Errorf("failed to run scheduler for process %s: %w", process.Name, err)
					return
				}
			// Сюда добоавляем новые типы процессов: крон,....????
			default:
				err = fmt.Errorf("[flow] skipping process:%s:unknown type of flow:%s",
					process.Name, process.Type)
				utillogging.ErrorMessage(ctx, err.Error())
				errChan <- err
				return
			}
			utillogging.DebugMessage(ctx, fmt.Sprintf("[flow] process %s completed successfully", process.Name))
		}(process)
	}

	// Надо канал будет закрыть перед выходом по хорошему
	go func() {
		wg.Wait()
		close(errChan)
	}()

	// От процессов получаем ошибки
	for err := range errChan {
		if err != nil {
			utillogging.ErrorMessage(ctx, fmt.Sprintf("[flow] process error: %v", err))
			return err
		}
	}

	utillogging.DebugMessage(ctx, "[flow] all processes completed successfully")
	return nil
}
