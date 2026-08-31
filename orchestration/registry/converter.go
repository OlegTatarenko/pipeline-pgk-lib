package registry

import "github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/ports"

type ConvertersRegistry struct {
	functions map[string]ports.ConverterFunc
}

// GetConverterFunction ...
func (r *ConvertersRegistry) GetConverterFunction(name string) (ports.ConverterFunc, bool) {
	fn, ok := r.functions[name]
	return fn, ok
}

// RegisterConverterFunction ...
func (r *ConvertersRegistry) RegisterConverterFunction(name string, fn ports.ConverterFunc) {
	r.functions[name] = fn
}

// NewConvertorRegistry ...
func NewConvertorRegistry() *ConvertersRegistry {
	return &ConvertersRegistry{
		functions: make(map[string]ports.ConverterFunc),
	}
}
