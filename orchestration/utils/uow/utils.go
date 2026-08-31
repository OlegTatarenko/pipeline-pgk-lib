package uow

import (
	"context"
	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/ports"
)

type uowKey string

const (
	uowKeyValue uowKey = "uow"
)

// WithUOW добавляем uow в контекст
func WithUOW(ctx context.Context, uow ports.UnitOfWork) context.Context {
	return context.WithValue(ctx, uowKeyValue, uow)
}

// UOWFromContext вытягивает uow из контекста
func UOWFromContext(ctx context.Context) (ports.UnitOfWork, bool) {
	uow, ok := ctx.Value(uowKeyValue).(ports.UnitOfWork)
	return uow, ok
}
