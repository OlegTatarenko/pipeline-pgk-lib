package flow

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	utillogging "github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/utils/logging"
	"strings"

	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration"
	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/components/api"
	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/components/apihandler"
	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/components/converter"
	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/components/handler"
	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/components/healthhandler"
	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/components/listener"
	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/components/repository"
	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/components/scheduler"
	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/components/sender"
	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/components/validation"
	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/options"
	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/ports"
)

// ProcessBuilder ...
type ProcessBuilder struct {
	validationRegistry ports.ValidationFunctionRegistry
	modelRegistry      ports.ModelRegistry
	convertersRegistry ports.ConverterFnRegistry
	repositoryRegistry ports.RepositoryFnRegistry
	dlq                ports.DLQ
	checkerMap         map[string]ports.Checker
}

// NewProcessBuilder ...
func NewProcessBuilder(validationRegistry ports.ValidationFunctionRegistry, modelRegistry ports.ModelRegistry, convertersRegistry ports.ConverterFnRegistry, repositoryRegistry ports.RepositoryFnRegistry, dlq ports.DLQ, checkerMap map[string]ports.Checker) *ProcessBuilder {
	return &ProcessBuilder{
		validationRegistry: validationRegistry,
		modelRegistry:      modelRegistry,
		convertersRegistry: convertersRegistry,
		repositoryRegistry: repositoryRegistry,
		dlq:                dlq,
		checkerMap:         checkerMap,
	}
}

// CreateProcess создает процесс
func (pb *ProcessBuilder) CreateProcess(ctx context.Context, typeName string, config map[string]interface{}) (step ports.Process, err error) {
	var data []byte
	switch {
	case typeName == orchestration.APIProcessName:
		var cfg options.APIConfig
		data, err = json.Marshal(config)
		if err != nil {
			return nil, fmt.Errorf("marshal error: %w", err)
		}
		if err = json.Unmarshal(data, &cfg); err != nil {
			return nil, fmt.Errorf("unmarshal options: %w", err)
		}
		return api.NewAPIProcess(ctx, cfg)
	case typeName == orchestration.APIHandlerProcessName:
		var cfg options.APIHandlerConfig
		data, err = json.Marshal(config)
		if err != nil {
			return nil, fmt.Errorf("marshal error: %w", err)
		}
		if err = json.Unmarshal(data, &cfg); err != nil {
			return nil, fmt.Errorf("unmarshal options: %w", err)
		}
		return apihandler.NewAPIHandlerProcess(ctx, cfg)
	case typeName == orchestration.ListenerProcessName:
		var cfg options.ListenerConfig
		data, err = json.Marshal(config)
		if err != nil {
			return nil, fmt.Errorf("marshal error: %w", err)
		}
		if err = json.Unmarshal(data, &cfg); err != nil {
			return nil, fmt.Errorf("unmarshal options: %w", err)
		}
		return listener.NewListenerProcess(ctx, cfg)
	case typeName == orchestration.HandlerProcessName:
		var cfg options.HandlerConfig
		data, err = json.Marshal(config)
		if err != nil {
			return nil, fmt.Errorf("marshal error: %w", err)
		}
		if err = json.Unmarshal(data, &cfg); err != nil {
			return nil, fmt.Errorf("unmarshal options: %w", err)
		}
		model, ok := pb.modelRegistry.GetModel(cfg.ModelName)
		if !ok {
			return nil, fmt.Errorf("model not found: %s", cfg.ModelName)
		}
		cfg.Model = model
		return handler.NewHandlerProcess(ctx, cfg)
	case typeName == orchestration.SenderProcessName:
		var cfg options.SenderConfig
		data, err = json.Marshal(config)
		if err != nil {
			return nil, fmt.Errorf("marshal error: %w", err)
		}
		if err = json.Unmarshal(data, &cfg); err != nil {
			return nil, fmt.Errorf("unmarshal options: %w", err)
		}
		utillogging.DebugMessage(ctx,
			fmt.Sprintf("[new_sender process] init sender config:%v", cfg))
		return sender.NewSender(ctx, cfg)
	case typeName == orchestration.ValidationProcessName:
		var cfg options.ValidationConfig
		data, err = json.Marshal(config)
		if err != nil {
			return nil, fmt.Errorf("marshal error: %w", err)
		}
		if err = json.Unmarshal(data, &cfg); err != nil {
			return nil, fmt.Errorf("unmarshal options: %w", err)
		}

		// Получаем функцию валидации из validation
		if pb.validationRegistry == nil {
			return nil, errors.New("validation validation is required for validation process")
		}
		validationFn, ok := pb.validationRegistry.GetValidationFunction(cfg.Name)
		if !ok {
			return nil, fmt.Errorf("validation function not found: %s", cfg.Name)
		}

		// Добавляем функцию валидации в конфиг
		cfg.ValidationFunction = options.ValidationFunction(validationFn)
		// Создаем валидатор
		return validation.NewValidator(ctx, cfg)
	case typeName == orchestration.SchedulerProcessName:
		var cfg options.SchedulerConfig
		data, err = json.Marshal(config)
		if err != nil {
			return nil, fmt.Errorf("marshal error: %w", err)
		}
		if err = json.Unmarshal(data, &cfg); err != nil {
			return nil, fmt.Errorf("unmarshal options: %w", err)
		}
		return scheduler.NewSchedulerProcess(ctx, cfg)
	case typeName == orchestration.HealthHandlerProcessName:
		var cfg options.HealthHandlerConfig
		data, err = json.Marshal(config)
		if err != nil {
			return nil, fmt.Errorf("marshal error: %w", err)
		}
		if err = json.Unmarshal(data, &cfg); err != nil {
			return nil, fmt.Errorf("unmarshal options: %w", err)
		}
		checkerName, ok := config["checker"].(string)
		if !ok || checkerName == "" {
			return nil, fmt.Errorf("checker name is required for health_handler")
		}
		checker, ok := pb.checkerMap[checkerName]
		if !ok {
			return nil, fmt.Errorf("checker not found: %s", checkerName)
		}
		return healthhandler.NewHealthHandlerProcess(ctx, cfg, checker)
	case strings.Contains(typeName, orchestration.RepositoryProcessName):
		var cfg options.RepositoryConfig
		data, err = json.Marshal(config)
		if err != nil {
			return nil, fmt.Errorf("marshal error: %w", err)
		}
		if err = json.Unmarshal(data, &cfg); err != nil {
			return nil, fmt.Errorf("unmarshal options: %w", err)
		}
		if cfg.RepositoryFnNames != nil {
			for _, fnName := range cfg.RepositoryFnNames {
				repositoryFn, ok := pb.repositoryRegistry.GetRepositoryFunction(fnName)
				if !ok {
					return nil,
						fmt.Errorf("repository function not found:repositoryName:%s:fnName:%s",
							cfg.Name, fnName)
				}
				if cfg.RepositoryFns == nil {
					cfg.RepositoryFns = make(map[string]options.RepositoryFunc)
				}
				cfg.RepositoryFns[fnName] = options.RepositoryFunc(repositoryFn)
			}
		}
		return repository.NewRepository(ctx, cfg)
	case strings.Contains(typeName, orchestration.ConverterProcessName):
		var (
			cfg options.ConverterConfig
			ok  bool
		)
		data, err = json.Marshal(config)
		if err != nil {
			return nil, fmt.Errorf("marshal error: %w", err)
		}
		if err = json.Unmarshal(data, &cfg); err != nil {
			return nil, fmt.Errorf("unmarshal options: %w", err)
		}
		// Добавляем в процесс логические функции при конвертации, вытаскиваем их из регистра по конфигу
		if cfg.Funcs != nil {
			for converterFnName, converterFnData := range cfg.Funcs {
				var (
					cF                   ports.ConverterFunc
					cFFieldName          []string
					converterFnDataArray []interface{}
				)
				cF, ok = pb.convertersRegistry.GetConverterFunction(converterFnName)
				if !ok {
					return nil, fmt.Errorf("converterFn not found: %s", converterFnName)
				}
				// Если у фукнции нет параметров и мы будем работать с данными
				if converterFnData != nil {
					converterFnDataArray, ok = converterFnData.([]interface{})
					if !ok {
						return nil, fmt.Errorf("converterFn field not found correct format:%T", converterFnData)
					}
					for _, converterFnDataElement := range converterFnDataArray {
						var cFFieldNameString string
						cFFieldNameString, ok = converterFnDataElement.(string)
						if !ok {
							return nil, fmt.Errorf("converterFn field name not correct format:%T", converterFnDataElement)
						}
						cFFieldName = append(cFFieldName, cFFieldNameString)
					}
				}
				if cfg.ConverterFns == nil {
					cfg.ConverterFns = make(map[string]options.ConverterFuncWithParam)
				}
				cfg.ConverterFns[converterFnName] = options.ConverterFuncWithParam{
					Fn:     options.ConverterFunc(cF),
					Params: cFFieldName,
				}
			}
		}
		return converter.NewConverterProcess(ctx, cfg)
	default:
		return nil, errors.New("process not found: " + typeName)
	}
}
