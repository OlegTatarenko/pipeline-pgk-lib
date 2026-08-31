package repository

import (
	"context"
	"fmt"

	"github.com/Masterminds/squirrel"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/ports"
	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/utils/metrics"
)

type sqlSetBuilder struct {
	*sqlBuildExecuter
}

func (s *sqlSetBuilder) setUOW(uow ports.UnitOfWork) {
	s.SetUOW(uow)
}

func (s *sqlSetBuilder) buildAndExec(ctx context.Context, data map[string]interface{}) (output []map[string]interface{}, err error) {
	var (
		buildedQuery string
		buildedArgs  []interface{}
	)

	var result pgconn.CommandTag

	buildedQuery, buildedArgs, err = s.buildSet(data)
	if err != nil {
		return nil, err
	}
	result, err = s.uow.Exec(ctx, buildedQuery, buildedArgs...)
	if err != nil {
		metrics.IncPostgresWriteError(metrics.PostgresOperationUpdate, s.Name)
		return nil, err
	}
	// при обновлении отдаем все то же самое, что получали на вход
	if result.RowsAffected() == 0 {
		if s.SkipOutputOnNoRows {
			return []map[string]interface{}{}, nil
		}
		// Прокидываем кастомную ошибку для АПИ
		err = ports.NewLogicError(fmt.Sprintf("no rows was updated for %s", s.Name))
	}
	return []map[string]interface{}{data}, err
}

func (s *sqlBuildExecuter) buildSet(inputArgs map[string]interface{}) (query string, args []interface{}, err error) {
	squirrelBuilder := squirrel.Update(s.Table)
	for _, setFieldName := range s.Sets {
		if argValue, exist := inputArgs[setFieldName]; exist {
			squirrelBuilder = squirrelBuilder.Set(setFieldName, argValue)
		}
	}
	for field, value := range inputArgs {
		if _, exist := s.Where[field]; exist {
			squirrelBuilder = squirrelBuilder.Where(squirrel.Eq{field: value})
		}
	}
	squirrelBuilder = squirrelBuilder.PlaceholderFormat(squirrel.Dollar)
	return squirrelBuilder.ToSql()
}

func newSQLSetBuilder(s *sqlBuildExecuter) sqlBuildExecuterer {
	return &sqlSetBuilder{
		sqlBuildExecuter: s,
	}
}
