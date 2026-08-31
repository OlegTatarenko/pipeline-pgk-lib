package repository

import (
	"context"

	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/ports"
)

type sqlBuildExecuterer interface {
	buildAndExec(ctx context.Context, data map[string]interface{}) (output []map[string]interface{}, err error)
	setUOW(uow ports.UnitOfWork)
}
