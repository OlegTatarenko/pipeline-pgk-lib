package ports

type ConverterFunc func(fieldNames []string, input []map[string]any) (output []map[string]any)

type ConverterFnRegistry interface {
	GetConverterFunction(name string) (ConverterFunc, bool)
	RegisterConverterFunction(name string, fn ConverterFunc)
}
