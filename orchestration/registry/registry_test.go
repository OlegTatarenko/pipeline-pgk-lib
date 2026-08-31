package registry

import (
	"context"
	"reflect"
	"testing"
)

func TestRegistriesRegisterLookupAndMissing(t *testing.T) {
	converters := NewConvertorRegistry()
	converterFn := func(_ []string, input []map[string]any) []map[string]any { return input }
	converters.RegisterConverterFunction("c", converterFn)
	if _, ok := converters.GetConverterFunction("c"); !ok {
		t.Fatal("converter not found")
	}
	if _, ok := converters.GetConverterFunction("missing"); ok {
		t.Fatal("missing converter found")
	}

	validations := NewValidationRegistry()
	validationFn := func(context.Context, any) (bool, error) { return true, nil }
	validations.RegisterValidationFunction("v", validationFn)
	if _, ok := validations.GetValidationFunction("v"); !ok {
		t.Fatal("validation not found")
	}
	if _, ok := validations.GetValidationFunction("missing"); ok {
		t.Fatal("missing validation found")
	}

	repositories := NewRepositoryRegistry()
	repositoryFn := func(context.Context, []map[string]any) ([]map[string]any, error) { return nil, nil }
	repositories.RegisterRepositoryFunction("r", repositoryFn)
	if _, ok := repositories.GetRepositoryFunction("r"); !ok {
		t.Fatal("repository not found")
	}
	if _, ok := repositories.GetRepositoryFunction("missing"); ok {
		t.Fatal("missing repository found")
	}

	models := NewModelRegistry()
	modelType := reflect.TypeOf(struct{ ID int }{})
	models.RegisterModel("m", modelType)
	if got, ok := models.GetModel("m"); !ok || got != modelType {
		t.Fatalf("model=%v ok=%v", got, ok)
	}
	if _, ok := models.GetModel("missing"); ok {
		t.Fatal("missing model found")
	}
}
