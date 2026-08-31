package ports

import (
	"context"
	"reflect"
)

type ModelRegistry interface {
	GetModel(name string) (reflect.Type, bool)
}

// ValidationFn ...
type ValidationFn func(ctx context.Context, input any) (pass bool, err error)

// ValidationFunctionRegistry ...
type ValidationFunctionRegistry interface {
	GetValidationFunction(name string) (ValidationFn, bool)
	RegisterValidationFunction(name string, fn ValidationFn)
}

type RepositoryFn func(ctx context.Context, inputMaps []map[string]any) (outputMaps []map[string]any, err error)

// RepositoryFunctionRegistry ...
type RepositoryFnRegistry interface {
	GetRepositoryFunction(name string) (RepositoryFn, bool)
	RegisterRepositoryFunction(name string, fn RepositoryFn)
}
