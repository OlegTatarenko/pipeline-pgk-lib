package converter

import (
	"context"
	"reflect"
	"strings"
	"testing"

	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/options"
)

func TestNewConverterProcessValidation(t *testing.T) {
	tests := []struct {
		name string
		cfg  options.ConverterConfig
		want string
	}{
		{name: "bad field", cfg: options.ConverterConfig{Name: "x", Type: "input_converter", ConvertFields: []any{"a"}}, want: "failed to parse"},
		{name: "empty fields", cfg: options.ConverterConfig{Name: "x", Type: "input_converter"}, want: "empty"},
		{name: "unknown type", cfg: options.ConverterConfig{Name: "x", Type: "wat", ConvertFields: []any{"a::b"}}, want: "unknown converter"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := NewConverterProcess(context.Background(), tt.cfg)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("err=%v, want substring %q", err, tt.want)
			}
		})
	}
}

func TestInputConverterRunFlattensMapsAndAppliesFunction(t *testing.T) {
	proc, err := NewConverterProcess(context.Background(), options.ConverterConfig{
		Name:          "input",
		Type:          "input_converter",
		ConvertFields: []any{"data.items.plu::plu", "shop_id::shop"},
		ConverterFns: map[string]options.ConverterFuncWithParam{
			"constant": {
				Params: []string{"status"},
				Fn: func(fields []string, input []map[string]any) []map[string]any {
					for _, row := range input {
						for _, field := range fields {
							row[field] = "ready"
						}
					}
					return input
				},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	got, err := proc.Run(context.Background(), map[string]any{
		"shop_id": 7,
		"data": map[string]any{"items": []any{
			map[string]any{"plu": "a"},
			map[string]any{"plu": "b"},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	want := []map[string]any{
		{"plu": "a", "shop": float64(7), "status": "ready"},
		{"plu": "b", "shop": float64(7), "status": "ready"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %#v, want %#v", got, want)
	}
}

func TestInputConverterRunRejectsUnmarshalableInput(t *testing.T) {
	c := &InputConverter{Converter: &Converter{InputOutputFields: map[string]string{"x": "x"}}}
	_, err := c.Run(context.Background(), map[string]any{"bad": make(chan int)})
	if err == nil || !strings.Contains(err.Error(), "marshal") {
		t.Fatalf("err=%v", err)
	}
}

func TestOutputConverterRun(t *testing.T) {
	c := &OutputConverter{Converter: &Converter{
		InputOutputFields: map[string]string{"id": "data.id", "zone": "zone"},
		GrKeys:            []string{"zone"},
	}}
	got, err := c.Run(context.Background(), []map[string]any{
		{"id": 1, "zone": "cold"},
		{"id": 2, "zone": "cold"},
		{"id": 3, "zone": "dry"},
	})
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]any{
		// Regression: nested regular fields currently retain only the first map.
		"data": map[string]any{"id": 1},
		"zone": []any{"cold", "dry"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %#v, want %#v", got, want)
	}

	split := &OutputConverter{Converter: &Converter{
		InputOutputFields: map[string]string{"id": "id"},
		SplitData:         true,
	}}
	got, err = split.Run(context.Background(), []map[string]any{{"id": 1}})
	if err != nil || !reflect.DeepEqual(got, []map[string]any{{"id": 1}}) {
		t.Fatalf("split got=%#v err=%v", got, err)
	}

	original := "bad"
	got, err = c.Run(context.Background(), original)
	if err == nil || got != original {
		t.Fatalf("invalid input got=%#v err=%v", got, err)
	}
}

func TestMapInternalSlicesBoundaries(t *testing.T) {
	if got := mapInternalSlices(map[string]any{}, nil); !reflect.DeepEqual(got, []map[string]any{{}}) {
		t.Fatalf("empty map: %#v", got)
	}
	input := map[string]any{
		"items": []any{map[string]any{"id": 1}, []any{2, 3}},
		"skip":  "x",
	}
	got := mapInternalSlices(input, map[string]string{"items.id": "id"})
	if !reflect.DeepEqual(got, []map[string]any{{"items.id": 1}, {"items": 2}, {"items": 3}}) {
		t.Fatalf("nested slices: %#v", got)
	}
	if current, child := isPathAllowed("x", nil); !current || child {
		t.Fatalf("empty paths current=%v child=%v", current, child)
	}
	if current, child := isPathAllowed("items", map[string]string{"items.id": "id"}); current || !child {
		t.Fatalf("parent path current=%v child=%v", current, child)
	}
}

func TestHandleRegularFieldMapConflictDocumentsCurrentBehavior(t *testing.T) {
	// Regression: the implementation currently re-reads the existing map instead
	// of the incoming map, so new keys are silently discarded.
	target := map[string]any{"data": map[string]any{"old": 1}}
	handleRegularField(target, "data", map[string]any{"new": 2})
	want := map[string]any{"old": 1}
	if !reflect.DeepEqual(target["data"], want) {
		t.Fatalf("current behavior changed: got %#v, want %#v", target["data"], want)
	}
}
