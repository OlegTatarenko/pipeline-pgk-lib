package flow

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/valyala/fasthttp"

	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration"
	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/external/kafka"
	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/ports"
	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/registry"
	utilsuow "github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/utils/uow"
)

type processFunc func(context.Context, any) (any, error)

func (f processFunc) Run(ctx context.Context, input any) (any, error) { return f(ctx, input) }

type testUOW struct {
	ports.UnitOfWork
}

func contextWithUOW() context.Context {
	return utilsuow.WithUOW(context.Background(), &testUOW{})
}

type namedProcess struct {
	name string
	fn   processFunc
}

func (p namedProcess) Name() string                                    { return p.name }
func (p namedProcess) Run(ctx context.Context, input any) (any, error) { return p.fn(ctx, input) }

type dlqRecord struct {
	mu      sync.Mutex
	topic   string
	handler string
	message []byte
	detail  string
	err     error
}

func (d *dlqRecord) Push(_ context.Context, topic, handler string, message []byte, detail string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.topic, d.handler, d.message, d.detail = topic, handler, message, detail
	return d.err
}

func TestFlowExecutorRunsTreeAndSkipRules(t *testing.T) {
	executor := NewFlowExecutor("main", nil)
	childInputs := make(chan any, 1)
	handler := &ProcessNode{
		typeName: orchestration.HandlerProcessName,
		step: processFunc(func(context.Context, any) (any, error) {
			return map[string]any{"id": 1}, nil
		}),
		children: []*ProcessNode{{
			typeName: "child",
			step: processFunc(func(_ context.Context, input any) (any, error) {
				childInputs <- input
				return "done", nil
			}),
		}},
	}
	if _, err := executor.runChildNodes(context.Background(), handler, []byte("event")); err == nil ||
		!strings.Contains(err.Error(), "no pool connection") {
		t.Fatalf("missing transaction context err=%v", err)
	}
	ctx := contextWithUOW()
	got, err := executor.runChildNodes(ctx, handler, []byte("event"))
	if err != nil || got != "done" {
		t.Fatalf("got=%#v err=%v", got, err)
	}
	if input := <-childInputs; !reflect.DeepEqual(input, map[string]any{"id": 1}) {
		t.Fatalf("child input=%#v", input)
	}

	handler.step = processFunc(func(context.Context, any) (any, error) { return nil, nil })
	got, err = executor.runChildNodes(ctx, handler, "input")
	if err != nil || got != nil {
		t.Fatalf("skipped got=%#v err=%v", got, err)
	}
	validation := &ProcessNode{
		typeName: orchestration.ValidationProcessName,
		step:     processFunc(func(context.Context, any) (any, error) { return false, nil }),
		children: handler.children,
	}
	got, err = executor.runChildNodes(ctx, validation, "input")
	if err != nil || got != false {
		t.Fatalf("validation got=%#v err=%v", got, err)
	}
	if _, err := executor.runChildNodes(context.Background(), nil, nil); err == nil {
		t.Fatal("nil node accepted")
	}
	if _, err := executor.runNode(context.Background(), &ProcessNode{typeName: "bad"}, nil); err == nil {
		t.Fatal("nil step accepted")
	}
}

func TestProcessEventWritesDLQAndContinues(t *testing.T) {
	dlq := &dlqRecord{}
	executor := NewFlowExecutor("listener", &ProcessNode{
		children: []*ProcessNode{
			{
				typeName: orchestration.HandlerProcessName,
				step: namedProcess{name: "broken-handler", fn: func(context.Context, any) (any, error) {
					return nil, errors.New("provider failed")
				}},
			},
			{
				typeName: orchestration.HandlerProcessName,
				step: processFunc(func(context.Context, any) (any, error) {
					return "processed", nil
				}),
			},
		},
	})
	executor.WithDLQ(dlq)
	processed, err := executor.processEvent(contextWithUOW(), "input-topic", []byte("body"))
	if err != nil || !processed {
		t.Fatalf("processed=%v err=%v", processed, err)
	}
	if dlq.topic != "input-topic" || dlq.handler != "broken-handler" || !strings.Contains(dlq.detail, "provider failed") {
		t.Fatalf("dlq=%#v", dlq)
	}
}

func TestRunListenerFlowCommitsProcessedAndUnprocessedEvents(t *testing.T) {
	var commits int
	listener := processFunc(func(_ context.Context, input any) (any, error) {
		ch := input.(chan kafka.Event)
		ch <- kafka.Event{InputTopic: "in", EventBytes: []byte("one"), Commit: func() error {
			commits++
			return nil
		}}
		ch <- kafka.Event{InputTopic: "in", EventBytes: []byte("two"), Commit: func() error {
			commits++
			return errors.New("commit failed")
		}}
		close(ch)
		return nil, nil
	})
	handler := &ProcessNode{
		typeName: orchestration.HandlerProcessName,
		step: processFunc(func(_ context.Context, input any) (any, error) {
			if string(input.([]byte)) == "one" {
				return true, nil
			}
			return nil, nil
		}),
	}
	executor := NewFlowExecutor("listener", &ProcessNode{
		typeName: orchestration.ListenerProcessName,
		step:     listener,
		children: []*ProcessNode{handler},
	})
	if err := executor.RunListenerFlow(context.Background(), 2); err != nil {
		t.Fatal(err)
	}
	if commits != 2 {
		t.Fatalf("commits=%d", commits)
	}
}

func TestRunListenerFlowValidationAndCancellation(t *testing.T) {
	if err := NewFlowExecutor("x", nil).RunListenerFlow(context.Background(), 1); err == nil {
		t.Fatal("nil main accepted")
	}
	wrong := NewFlowExecutor("x", &ProcessNode{typeName: "handler", step: processFunc(func(context.Context, any) (any, error) {
		return nil, nil
	})})
	if err := wrong.RunListenerFlow(context.Background(), 1); err == nil {
		t.Fatal("wrong main type accepted")
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	executor := NewFlowExecutor("listener", &ProcessNode{
		typeName: orchestration.ListenerProcessName,
		step: processFunc(func(ctx context.Context, input any) (any, error) {
			close(input.(chan kafka.Event))
			return nil, ctx.Err()
		}),
	})
	if err := executor.RunListenerFlow(ctx, 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("err=%v", err)
	}
}

func TestFlowBuilderValidation(t *testing.T) {
	builder := NewFlowBuilder(nil)
	if err := builder.ValidateProcessTree(nil); err == nil {
		t.Fatal("nil tree accepted")
	}
	if err := builder.ValidateProcessTree(&ProcessNode{typeName: "x"}); err == nil {
		t.Fatal("nil step accepted")
	}
	root := &ProcessNode{
		typeName: "root",
		step:     processFunc(func(context.Context, any) (any, error) { return nil, nil }),
		children: []*ProcessNode{{typeName: "child"}},
	}
	if err := builder.ValidateProcessTree(root); err == nil || !strings.Contains(err.Error(), "child 0") {
		t.Fatalf("err=%v", err)
	}
	root.children[0].step = processFunc(func(context.Context, any) (any, error) { return nil, nil })
	if err := builder.ValidateProcessTree(root); err != nil {
		t.Fatal(err)
	}
}

func TestProcessBuilderCreatesDeterministicProcesses(t *testing.T) {
	validations := registry.NewValidationRegistry()
	validations.RegisterValidationFunction("valid", func(context.Context, any) (bool, error) { return true, nil })
	models := registry.NewModelRegistry()
	models.RegisterModel("request", reflect.TypeOf(struct{ ID string }{}))
	converters := registry.NewConvertorRegistry()
	converters.RegisterConverterFunction("constant", func(fields []string, rows []map[string]any) []map[string]any {
		for _, row := range rows {
			for _, field := range fields {
				row[field] = "x"
			}
		}
		return rows
	})
	builder := NewProcessBuilder(validations, models, converters, registry.NewRepositoryRegistry(), nil, nil)

	configs := []struct {
		typeName string
		cfg      map[string]any
	}{
		{typeName: orchestration.APIHandlerProcessName, cfg: map[string]any{"name": "api", "uri": "/x", "method_type": "GET"}},
		{typeName: orchestration.ValidationProcessName, cfg: map[string]any{"name": "valid"}},
		{typeName: orchestration.HandlerProcessName, cfg: map[string]any{"name": "h", "input_model": "request", "event": "e", "shop_ids": []any{1}}},
		{typeName: orchestration.SchedulerProcessName, cfg: map[string]any{"name": "s", "interval": "1h"}},
		{typeName: orchestration.ConverterProcessName, cfg: map[string]any{
			"name": "c", "type": "input_converter", "convert_fields": []any{"id::id"},
			"converter_fns": map[string]any{"constant": []any{"value"}},
		}},
	}
	for _, tc := range configs {
		t.Run(tc.typeName, func(t *testing.T) {
			if _, err := builder.CreateProcess(context.Background(), tc.typeName, tc.cfg); err != nil {
				t.Fatal(err)
			}
		})
	}
	for _, tc := range []struct {
		typeName string
		cfg      map[string]any
	}{
		{typeName: "unknown", cfg: map[string]any{}},
		{typeName: orchestration.ValidationProcessName, cfg: map[string]any{"name": "missing"}},
		{typeName: orchestration.HandlerProcessName, cfg: map[string]any{"name": "h", "input_model": "missing", "shop_ids": []any{1}}},
		{typeName: orchestration.ConverterProcessName, cfg: map[string]any{
			"name": "c", "type": "input_converter", "convert_fields": []any{"id::id"},
			"converter_fns": map[string]any{"missing": nil},
		}},
	} {
		if _, err := builder.CreateProcess(context.Background(), tc.typeName, tc.cfg); err == nil {
			t.Fatalf("type=%s cfg=%#v accepted", tc.typeName, tc.cfg)
		}
	}
}

func TestProcessConfigExpansionAndMerging(t *testing.T) {
	list = typeList{Types: map[string]map[string]any{
		"handler": {
			"root":  map[string]any{"topic": "TOPIC_ENV", "literal": "x"},
			"child": map[string]any{},
		},
	}}
	p := Process{
		Name: "root", Type: "handler",
		NextProcess: map[string]any{
			"child": map[string]any{"type": "handler", "extra": 7},
		},
	}
	if err := uploadConfig(&p, map[string]any{"TOPIC_ENV": "events"}); err != nil {
		t.Fatal(err)
	}
	if p.Config["topic"] != "events" || p.Config["literal"] != "x" {
		t.Fatalf("root config=%#v", p.Config)
	}
	child := p.NextProcess["child"].(*Process)
	if child.Config["extra"] != 7 || child.Config["name"] != "child" {
		t.Fatalf("child config=%#v", child.Config)
	}

	parent := Process{Name: "p", NextProcess: map[string]any{
		"same": map[string]any{"type": "handler"},
	}}
	err := parent.addNextProcess(Process{
		Name: "same", Type: "handler",
		NextProcess: map[string]any{"leaf": map[string]any{"type": "validation"}},
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestSetResponse(t *testing.T) {
	var ctx fasthttp.RequestCtx
	setResponse(&ctx, fasthttp.StatusBadRequest, "bad", []byte(`{"error":true}`))
	if ctx.Response.StatusCode() != fasthttp.StatusBadRequest ||
		string(ctx.Response.Header.ContentType()) != "application/json" ||
		string(ctx.Response.Body()) != `{"error":true}` {
		t.Fatalf("status=%d content-type=%q body=%q",
			ctx.Response.StatusCode(), ctx.Response.Header.ContentType(), ctx.Response.Body())
	}
	setResponse(&ctx, fasthttp.StatusNotFound, "missing", nil)
	// Regression: ResponseError currently serializes exported Go field names.
	if !strings.Contains(string(ctx.Response.Body()), `"Message":"missing"`) {
		t.Fatalf("error body=%q", ctx.Response.Body())
	}
}

func TestAPIHandlerResponses(t *testing.T) {
	tests := []struct {
		name   string
		step   ports.Process
		status int
	}{
		{
			name: "success",
			step: processFunc(func(context.Context, any) (any, error) {
				return map[string]any{"ok": true}, nil
			}),
			status: fasthttp.StatusOK,
		},
		{
			name: "not found",
			step: processFunc(func(context.Context, any) (any, error) {
				return nil, ports.NewHandlerError("wrong route")
			}),
			status: fasthttp.StatusNotFound,
		},
		{
			name: "logic error",
			step: processFunc(func(context.Context, any) (any, error) {
				return nil, ports.NewLogicError("invalid")
			}),
			status: fasthttp.StatusBadRequest,
		},
		{
			name: "internal error",
			step: processFunc(func(context.Context, any) (any, error) {
				return nil, errors.New("broken")
			}),
			status: fasthttp.StatusInternalServerError,
		},
		{
			name: "malformed success",
			step: processFunc(func(context.Context, any) (any, error) {
				return make(chan int), nil
			}),
			status: fasthttp.StatusInternalServerError,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			executor := NewFlowExecutor("api", &ProcessNode{
				typeName: orchestration.APIProcessName,
				children: []*ProcessNode{{typeName: orchestration.APIHandlerProcessName, step: tc.step}},
			})
			var ctx fasthttp.RequestCtx
			ctx.Request.SetRequestURI("/resource")
			executor.Handler(contextWithUOW())(&ctx)
			if ctx.Response.StatusCode() != tc.status {
				t.Fatalf("status=%d body=%q", ctx.Response.StatusCode(), ctx.Response.Body())
			}
		})
	}
	executor := NewFlowExecutor("api", &ProcessNode{typeName: orchestration.APIProcessName})
	var missing fasthttp.RequestCtx
	missing.Request.SetRequestURI("/missing")
	executor.Handler(context.Background())(&missing)
	if missing.Response.StatusCode() != fasthttp.StatusNotFound {
		t.Fatalf("missing status=%d", missing.Response.StatusCode())
	}
	var metrics fasthttp.RequestCtx
	metrics.Request.SetRequestURI("/metrics")
	executor.Handler(context.Background())(&metrics)
	if metrics.Response.StatusCode() != fasthttp.StatusOK {
		t.Fatalf("metrics status=%d", metrics.Response.StatusCode())
	}
}

func TestRunAPIFlowAndSchedulerRunner(t *testing.T) {
	if err := NewFlowExecutor("api", nil).RunAPIFlow(context.Background()); err == nil {
		t.Fatal("nil api accepted")
	}
	wrong := NewFlowExecutor("api", &ProcessNode{typeName: "listener"})
	if err := wrong.RunAPIFlow(context.Background()); err == nil {
		t.Fatal("wrong api type accepted")
	}
	called := make(chan struct{}, 1)
	executor := NewFlowExecutor("api", &ProcessNode{
		typeName: orchestration.APIProcessName,
		step: processFunc(func(context.Context, any) (any, error) {
			called <- struct{}{}
			return nil, nil
		}),
	})
	if err := executor.RunAPIFlow(context.Background()); err != nil {
		t.Fatal(err)
	}
	<-called

	childCalls := 0
	schedulerExecutor := NewFlowExecutor("scheduler", &ProcessNode{
		typeName: orchestration.SchedulerProcessName,
		children: []*ProcessNode{
			{step: processFunc(func(context.Context, any) (any, error) {
				childCalls++
				return nil, nil
			})},
			{step: processFunc(func(context.Context, any) (any, error) {
				childCalls++
				return nil, errors.New("child failed")
			})},
		},
	})
	if err := (&schedulerRunner{executor: schedulerExecutor}).OnTick(contextWithUOW()); err != nil {
		t.Fatal(err)
	}
	if childCalls != 2 {
		t.Fatalf("child calls=%d", childCalls)
	}
	if err := NewFlowExecutor("s", nil).RunSchedulerFlow(context.Background()); err == nil {
		t.Fatal("nil scheduler accepted")
	}
}

func TestFlowDirectorValidationAndDelegation(t *testing.T) {
	var director FlowDirector
	if director.GetMainProcessName() != "" || director.Validate() == nil {
		t.Fatal("zero director accepted")
	}
	if err := director.RunListenerFlow(context.Background(), 1); err == nil {
		t.Fatal("nil listener executor accepted")
	}
	if err := director.RunSchedulerFlow(context.Background()); err == nil {
		t.Fatal("nil scheduler executor accepted")
	}
	if err := director.RunAPIFlow(context.Background()); err == nil {
		t.Fatal("nil api executor accepted")
	}

	builder := NewFlowBuilder(NewProcessBuilder(nil, nil, nil, nil, nil, nil))
	built, err := NewFlowDirector(context.Background(), *builder, "api-handler", map[string]any{
		"type": orchestration.APIHandlerProcessName, "name": "root",
		"uri": "/x", "method_type": "GET",
	})
	if err != nil {
		t.Fatal(err)
	}
	if built.GetMainProcessName() != "api-handler" || built.Validate() != nil {
		t.Fatalf("director=%#v", built)
	}
}

func TestBuildProcessTree(t *testing.T) {
	builder := NewFlowBuilder(NewProcessBuilder(nil, nil, nil, nil, nil, nil))
	child := &Process{Config: map[string]any{
		"type": orchestration.APIHandlerProcessName, "name": "child",
		"uri": "/child", "method_type": "GET",
	}}
	root, err := builder.BuildProcessTree(context.Background(), map[string]any{
		"type": orchestration.APIHandlerProcessName, "name": "root",
		"uri": "/root", "method_type": "GET",
		"next_process": map[string]any{"child": child},
	})
	if err != nil || len(root.children) != 1 {
		t.Fatalf("root=%#v err=%v", root, err)
	}
}

func TestParserRegistryAndLoadFlow(t *testing.T) {
	temp := t.TempDir()
	route := filepath.Join(temp, "internal")
	dir := filepath.Join(route, pipelineFolderName, "vendor")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	registryYAML := "types:\n  api_handler:\n    root:\n      uri: /root\n      method_type: GET\n"
	flowYAML := "processes:\n  root:\n    type: api_handler\n"
	if err := os.WriteFile(filepath.Join(dir, "00_registry.yml"), []byte(registryYAML), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "01_flow.yml"), []byte(flowYAML), 0o600); err != nil {
		t.Fatal(err)
	}
	previous, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chdir(temp); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chdir(previous) })
	list = typeList{}
	configs, err := LoadFlow(context.Background(), "internal", []string{"vendor"}, map[string]map[string]any{"vendor": {}})
	if err != nil {
		t.Fatal(err)
	}
	if len(configs) != 1 || configs[0].Processes["root"].Config["uri"] != "/root" {
		t.Fatalf("configs=%#v", configs)
	}

	if err := parseRegistryFile(context.Background(), filepath.Join(dir, "missing.yml")); err == nil {
		t.Fatal("missing registry accepted")
	}
	bad := filepath.Join(dir, "bad_registry.yml")
	if err := os.WriteFile(bad, []byte("types: ["), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := parseRegistryFile(context.Background(), bad); err == nil {
		t.Fatal("malformed registry accepted")
	}
}

func TestRunEmptyAndUnknownFlow(t *testing.T) {
	builder := *NewFlowBuilder(NewProcessBuilder(nil, nil, nil, nil, nil, nil))
	if err := Run(context.Background(), Config{}, builder); err != nil {
		t.Fatal(err)
	}
	err := Run(context.Background(), Config{Processes: map[string]Process{
		"bad": {Name: "bad", Type: "unknown", Config: map[string]any{"type": "unknown", "name": "bad"}},
	}}, builder)
	if err == nil {
		t.Fatal("unknown flow accepted")
	}
}

var _ ports.Process = processFunc(nil)
