package registry

import "github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/ports"

// ValidationRegistry ...
type ValidationRegistry struct {
	functions map[string]ports.ValidationFn
}

// NewValidationRegistry ...
func NewValidationRegistry() *ValidationRegistry {
	return &ValidationRegistry{
		functions: make(map[string]ports.ValidationFn),
	}
}

// RegisterValidationFunction регистрирует функцию валидации
func (r *ValidationRegistry) RegisterValidationFunction(name string, fn ports.ValidationFn) {
	r.functions[name] = fn
}

// GetValidationFunction получает функцию валидации
func (r *ValidationRegistry) GetValidationFunction(name string) (ports.ValidationFn, bool) {
	fn, ok := r.functions[name]
	return fn, ok
}
