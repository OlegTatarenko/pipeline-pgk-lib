package repository

import (
	"context"
	"fmt"
	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/external/postgres"
	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/options"
	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/ports"
	utillogging "github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/utils/logging"
	utilsuow "github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/utils/uow"
	"strings"
)

type repositoryFn func(ctx context.Context, inputMaps []map[string]interface{}) (outputMaps []map[string]interface{}, err error)

type Repository struct {
	executor           ports.DBExecutor
	Name               string
	Type               string
	ExecutorOnly       bool
	QueryCfpMap        map[string]interface{}
	Multiple           *bool
	repositoryFn       map[string]repositoryFn
	passthroughFields  []string
	skipOutputOnNoRows bool

	sqlBuildExecuterer
}

// GetExecutor ...
func (r *Repository) GetExecutor() ports.DBExecutor {
	return r.executor
}

// Run ...
func (r *Repository) Run(ctx context.Context, input any) (any, error) {
	var (
		ok     bool
		err    error
		inputs []map[string]any
		output = make([]map[string]any, 0, len(inputs))
		uow    ports.UnitOfWork
	)
	uow, ok = utilsuow.UOWFromContext(ctx)
	if !ok {
		err = fmt.Errorf("[%s] unit of work not found",
			r.Name)
		return input, err
	}
	if !r.ExecutorOnly {
		r.setUOW(uow)
	}

	inputs, ok = input.([]map[string]interface{})
	if !ok {
		return nil,
			fmt.Errorf("invalid type of input in repository:name:%s:invalid_type:%T",
				r.Name, input)
	}
	for fnName, fn := range r.repositoryFn {
		inputs, err = fn(ctx, inputs)
		if err != nil {
			return nil, fmt.Errorf("repositoryFn error:fnName:%s:error:%s", fnName, err.Error())
		}
	}
	if r.ExecutorOnly {
		return inputs, nil
	}
	for _, inputData := range inputs {
		var outputData []map[string]interface{}
		outputData, err = r.buildAndExec(ctx, inputData)
		if err != nil {
			err = fmt.Errorf("error in repository function:%s:%w",
				r.Name, err)
			return nil, err
		}
		if r.Multiple == nil {
			// Если в конфиге такой опции нет, то выполняем запрос один раз только
			// Оставшиеся значения прокидываем дальше
			// Если save без multiple - так как данные входной массив не меняется, то ОК
			// Если set без multiple - так как данные входной массив не меняется, то ОК
			output = inputs
			// Если get без multiple - то передадим дальше результат выполнения, без доп. нагрузки
			if strings.Contains(r.Type, "get") {
				r.applyPassthrough(inputData, outputData)
				output = outputData
			}
			break
		}
		if strings.Contains(r.Type, "get") {
			r.applyPassthrough(inputData, outputData)
		}
		if r.skipOutputOnNoRows && len(outputData) == 0 {
			continue
		}
		// Если будет save c multitiple - возвращает то, что сохранил, то есть ОК
		// Если будет set c multitiple - возвращает то, что сохранил, то есть ОК и передаем дальше
		// Если будет get с multitiple - то соберем общий массив с каждой операции, то есть ОК
		output = append(output, outputData...)
	}
	utillogging.DebugMessage(ctx,
		fmt.Sprintf("[repository] finished process:%s:result type:%T",
			r.Name, output))

	return output, nil
}

func (r *Repository) applyPassthrough(inputData map[string]any, outputData []map[string]any) {
	if len(r.passthroughFields) == 0 {
		return
	}
	for _, outputMap := range outputData {
		for _, fieldName := range r.passthroughFields {
			if _, exists := outputMap[fieldName]; exists {
				continue
			}
			if value, exists := inputData[fieldName]; exists {
				outputMap[fieldName] = value
			}
		}
	}
}

// NewRepository ...
func NewRepository(ctx context.Context, config options.RepositoryConfig) (process ports.Process, err error) {
	var (
		executor ports.DBExecutor
		sB       *sqlBuildExecuter
		r        = new(Repository)
	)
	executor, err = postgres.PGFromContext(ctx)
	if err != nil {
		err = fmt.Errorf("executor not found: %s", err.Error())
		return nil, err
	}
	r.executor = executor
	r.Name = config.Name
	r.Type = config.Type
	r.ExecutorOnly = config.ExecutorOnly
	if config.Multiple != nil {
		r.Multiple = config.Multiple
	}
	r.passthroughFields = config.PassthroughFields
	r.skipOutputOnNoRows = config.SkipOutputOnNoRows
	if config.ExecutorOnly {
		if len(config.RepositoryFns) == 0 {
			return nil, fmt.Errorf("repository %s: repository_fns required", r.Name)
		}
		for fnName, fn := range config.RepositoryFns {
			if r.repositoryFn == nil {
				r.repositoryFn = make(map[string]repositoryFn)
			}
			r.repositoryFn[fnName] = repositoryFn(fn)
		}
		return r, nil
	}
	r.QueryCfpMap = make(map[string]interface{})
	// TODO при возможном рефакторинге можно было бы использовать reflect,
	// но с учетом того, что процесс создается один раз при инициализации
	// и у нас ограниченное число возможных полей  для SQL запросов
	// это может быть бесссмысленно
	if config.InsertFields != nil {
		r.QueryCfpMap["insert_fields"] = config.InsertFields
	} else if config.SelectFields != nil {
		r.QueryCfpMap["select_fields"] = config.SelectFields
	} else if config.SetFields != nil {
		r.QueryCfpMap["set_fields"] = config.SetFields
	} else {
		return nil,
			fmt.Errorf("no insert/set/select fields found:query_name:%s:query_type:%s",
				r.Name, r.Type)
	}
	if config.WhereFields != nil {
		r.QueryCfpMap["where"] = config.WhereFields
	}
	if config.TableName == nil {
		return nil, fmt.Errorf("table name is missing:query_name:%s:query_type:%s",
			r.Name, r.Type)
	}
	r.QueryCfpMap["table_name"] = config.TableName
	if config.Suffix != nil {
		r.QueryCfpMap["suffix"] = config.Suffix
	}
	if config.Join != nil {
		r.QueryCfpMap["join"] = config.Join
	}
	if config.GroupBy != nil {
		r.QueryCfpMap["group_by"] = config.GroupBy
	}
	sB, err = newSQLBuildExecuter(ctx,
		fmt.Sprintf("name:%s:type:%s", r.Name, r.Type),
		r.executor,
		r.QueryCfpMap)
	if err != nil {
		return nil,
			fmt.Errorf("failed to create sql buildExecuter for repository:name:%s:type:%s:error:%s",
				r.Name, r.Type, err.Error())
	}
	if sB == nil {
		return nil,
			fmt.Errorf("sql buildexecuter is nil in repository or query wasn't found:name:%s:type:%s",
				r.Name, r.Type)
	}
	sB.SkipOutputOnNoRows = config.SkipOutputOnNoRows
	for fnName, fn := range config.RepositoryFns {
		if r.repositoryFn == nil {
			r.repositoryFn = make(map[string]repositoryFn)
		}
		r.repositoryFn[fnName] = repositoryFn(fn)
	}

	switch {
	case strings.Contains(r.Name, "save"):
		r.sqlBuildExecuterer = newSQLSaveBuilder(sB)
	case strings.Contains(r.Name, "set"):
		r.sqlBuildExecuterer = newSQLSetBuilder(sB)
	case strings.Contains(r.Name, "get"):
		r.sqlBuildExecuterer = newSQLGetBuilder(sB)
	default:
		err = fmt.Errorf("unsupported operations for sql builder:%s", r.Name)
	}
	return r, err
}
