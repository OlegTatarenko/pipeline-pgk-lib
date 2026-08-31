package repository

import (
	"context"

	"github.com/Masterminds/squirrel"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/ports"
	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/utils/metrics"
)

type sqlSaveBuilder struct {
	*sqlBuildExecuter
}

func (s *sqlSaveBuilder) setUOW(uow ports.UnitOfWork) {
	s.SetUOW(uow)
}

func (s *sqlSaveBuilder) buildAndExec(ctx context.Context, data map[string]any) (output []map[string]interface{}, err error) {
	var (
		buildedQuery string
		buildedArgs  []interface{}
		result       pgconn.CommandTag
	)

	buildedQuery, buildedArgs, err = s.buildInsert(data)
	if err != nil {
		return nil, err
	}
	result, err = s.uow.Exec(ctx, buildedQuery, buildedArgs...)
	if err != nil {
		metrics.IncPostgresWriteError(metrics.PostgresOperationInsert, s.Name)
		return nil, err
	}
	if result.RowsAffected() == 0 && s.SkipOutputOnNoRows {
		return nil, err
	}
	// при сохранении отдаем все то же самое, что получали на вход
	return []map[string]interface{}{data},
		err
}

func (s *sqlSaveBuilder) buildInsert(inputArgs map[string]interface{}) (query string, args []interface{}, err error) {
	squirrelBuilder := squirrel.Insert(s.Table)
	var columns []string
	var values []interface{}
	for _, insertFieldName := range s.Inserts {
		if argValue, exist := inputArgs[insertFieldName]; exist {
			columns = append(columns, insertFieldName)
			values = append(values, argValue)
		}
	}
	squirrelBuilder = squirrelBuilder.Columns(columns...)
	squirrelBuilder = squirrelBuilder.Values(values...)
	squirrelBuilder = squirrelBuilder.Suffix(s.Suffix)
	squirrelBuilder = squirrelBuilder.PlaceholderFormat(squirrel.Dollar)
	return squirrelBuilder.ToSql()
}

func newSQLSaveBuilder(s *sqlBuildExecuter) sqlBuildExecuterer {
	return &sqlSaveBuilder{
		sqlBuildExecuter: s,
	}
}
