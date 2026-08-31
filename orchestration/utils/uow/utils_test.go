package uow

import (
	"context"
	"testing"

	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/ports"
)

type uowStub struct{ ports.UnitOfWork }

func TestContextRoundTrip(t *testing.T) {
	ctx := context.Background()
	if _, ok := UOWFromContext(ctx); ok {
		t.Fatal("unexpected uow")
	}
	expected := &uowStub{}
	ctx = WithUOW(ctx, expected)
	if got, ok := UOWFromContext(ctx); !ok || got != expected {
		t.Fatalf("got=%#v ok=%v", got, ok)
	}
}
