package registry

import (
	"reflect"
)

// ModelRegistry ...
type ModelRegistry struct {
	models map[string]reflect.Type
}

// NewModelRegistry ...
func NewModelRegistry() *ModelRegistry {
	return &ModelRegistry{
		models: make(map[string]reflect.Type),
	}
}

// RegisterModel ...
func (r *ModelRegistry) RegisterModel(name string, modelType reflect.Type) {
	r.models[name] = modelType
}

// GetModel ...
func (r *ModelRegistry) GetModel(name string) (reflect.Type, bool) {
	t, ok := r.models[name]
	return t, ok
}
