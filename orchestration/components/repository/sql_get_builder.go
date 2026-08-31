package repository

import (
	"context"

	"github.com/Masterminds/squirrel"
	"github.com/jackc/pgx/v5"

	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/ports"
)

type sqlGetBuilder struct {
	*sqlBuildExecuter
}

func (s *sqlGetBuilder) setUOW(uow ports.UnitOfWork) {
	s.SetUOW(uow)
}

func (s *sqlGetBuilder) buildAndExec(ctx context.Context, data map[string]any) (output []map[string]any, err error) {
	var (
		buildedQuery string
		buildedArgs  []any
	)

	var rows pgx.Rows
	buildedQuery, buildedArgs, err = s.buildSelect(data)
	if err != nil {
		return nil, err
	}
	rows, err = s.uow.Query(ctx, buildedQuery, buildedArgs...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return s.resultMapping(rows)
}

func (s *sqlBuildExecuter) buildSelect(inputArgs map[string]any) (query string, args []any, err error) {
	squirrelBuilder := squirrel.Select(s.Selects...).From(s.Table)
	for field, value := range inputArgs {
		if _, exist := s.Where[field]; exist {
			squirrelBuilder = squirrelBuilder.Where(squirrel.Eq{field: value})
		}
	}
	for _, joinClause := range s.Join {
		squirrelBuilder = squirrelBuilder.InnerJoin(joinClause)
	}
	for _, groupByClause := range s.GroupBy {
		squirrelBuilder = squirrelBuilder.GroupBy(groupByClause)
	}
	squirrelBuilder = squirrelBuilder.PlaceholderFormat(squirrel.Dollar)
	return squirrelBuilder.ToSql()
}

func newSQLGetBuilder(s *sqlBuildExecuter) sqlBuildExecuterer {
	return &sqlGetBuilder{
		sqlBuildExecuter: s,
	}
}
