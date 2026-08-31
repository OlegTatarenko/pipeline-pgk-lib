package repository

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/ports"
	utillogging "github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/utils/logging"
)

type sqlBuildExecuter struct {
	Name               string
	Selects            []string
	Inserts            []string
	Sets               []string
	Table              string
	Where              map[string]interface{}
	Join               []string
	GroupBy            []string
	OrderBy            []string
	Limit              *uint64
	Suffix             string
	SkipOutputOnNoRows bool

	uow      ports.UnitOfWork
	executor ports.DBExecutor
}

// SetUOW ...
func (s *sqlBuildExecuter) SetUOW(uow ports.UnitOfWork) {
	s.uow = uow
}

func newSQLBuildExecuter(ctx context.Context, name string, exec ports.DBExecutor, cfg map[string]interface{}) (*sqlBuildExecuter, error) {
	var (
		err error
	)
	sB := &sqlBuildExecuter{
		Name:     name,
		executor: exec,
	}
	tableName, ok := cfg["table_name"].(*string)
	if !ok {
		return nil, fmt.Errorf("table name is required or format is invalid:name:%s", name)
	}
	sB.Table = *tableName
	delete(cfg, "table_name")

	for optName, optValue := range cfg {
		if optFn, exist := builderConfigMap[optName]; exist {
			err = optFn(optValue, sB)
			if err != nil {
				err = fmt.Errorf("failed to create sql builder:name=%s:err:%s",
					optName, err.Error())
				return nil, err
			}
		} else {
			utillogging.DebugMessage(ctx,
				fmt.Sprintf("sql builder option %s not found",
					optName))
		}
	}
	return sB, nil
}

type sqlBuilderWithArgs func(args any, s *sqlBuildExecuter) (err error)

var builderConfigMap = map[string]sqlBuilderWithArgs{
	"insert_fields": func(args any, s *sqlBuildExecuter) (err error) {
		var (
			insertFields []string
		)
		insertFields, err = convertCfgArray(args)

		s.Inserts = append(s.Selects, insertFields...)
		return
	},
	"select_fields": func(args any, s *sqlBuildExecuter) (err error) {
		var insertFields []string
		insertFields, err = convertCfgArray(args)
		s.Selects = append(s.Selects, insertFields...)
		return
	},
	"set_fields": func(args any, s *sqlBuildExecuter) (err error) {
		var setFields []string
		setFields, err = convertCfgArray(args)
		s.Sets = append(s.Selects, setFields...)
		return
	},
	"where": func(args any, s *sqlBuildExecuter) (err error) {
		var whereArgs []string
		whereArgs, err = convertCfgArray(args)
		s.Where = make(map[string]interface{})
		for _, whereArg := range whereArgs {
			s.Where[whereArg] = struct{}{}
		}
		return
	},
	"join": func(args any, s *sqlBuildExecuter) (err error) {
		var (
			joinStatements []string
		)
		joinStatements, err = convertCfgArray(args)
		s.Join = append(s.Join, joinStatements...)
		return err
	},
	"suffix": func(args any, s *sqlBuildExecuter) (err error) {
		var (
			suffix *string
			ok     bool
		)
		suffix, ok = args.(*string)
		if !ok {
			err = errors.New("invalid suffix argument")
			return
		}
		s.Suffix = lookupSuffix(*suffix)
		return
	},
	"group_by": func(args any, s *sqlBuildExecuter) (err error) {
		var (
			groupByStatements []string
		)
		groupByStatements, err = convertCfgArray(args)
		s.GroupBy = append(s.GroupBy, groupByStatements...)
		return err
	},
}

func convertCfgArray(args any) (output []string, err error) {
	var (
		argsArray []string
		ok        bool
	)
	argsArray, ok = args.([]string)
	if !ok {
		err = errors.New("sql builder arguments not string array")
		return
	}
	return argsArray, nil
}

func (s *sqlBuildExecuter) resultMapping(rows pgx.Rows) (output []map[string]interface{}, err error) {
	cols := rows.FieldDescriptions()
	for rows.Next() {
		values := make([]any, len(cols))
		valuePtrs := make([]any, len(cols))
		for i := range values {
			valuePtrs[i] = &values[i]
		}
		if err = rows.Scan(valuePtrs...); err != nil {
			err = fmt.Errorf("error scan data from db:query:%s:err:%s", s.Name, err.Error())
			return
		}
		rowMap := make(map[string]interface{})
		for i, col := range cols {
			var v interface{}
			val := values[i]
			b, ok := val.([]byte)
			if ok {
				v = string(b)
			} else {
				v = val
			}
			rowMap[col.Name] = v
		}
		output = append(output, rowMap)
	}
	if len(output) == 0 {
		// Прокидываем кастомную ошибку для АПИ
		err = ports.NewLogicError(fmt.Sprintf("no rows found:query:%s", s.Name))
	}
	return output, err
}
