package registry

import "github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/ports"

// RepositoryRegistry ...
type RepositoryRegistry struct {
	functions map[string]ports.RepositoryFn
}

// NewRepositoryRegistry ...
func NewRepositoryRegistry() *RepositoryRegistry {
	return &RepositoryRegistry{
		functions: make(map[string]ports.RepositoryFn),
	}
}

// RegisterRepositoryFunction регистрирует функцию репозитория
func (r *RepositoryRegistry) RegisterRepositoryFunction(name string, fn ports.RepositoryFn) {
	r.functions[name] = fn
}

// GetRepositoryFunction получает функцию репозитория
func (r *RepositoryRegistry) GetRepositoryFunction(name string) (ports.RepositoryFn, bool) {
	fn, ok := r.functions[name]
	return fn, ok
}
