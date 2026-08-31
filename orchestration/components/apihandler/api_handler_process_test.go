package apihandler

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/valyala/fasthttp"

	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/options"
	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/ports"
)

func TestAPIHandlerRun(t *testing.T) {
	proc, err := NewAPIHandlerProcess(context.Background(), options.APIHandlerConfig{
		Name: "jobs", URI: "/jobs", MethodType: "GET",
	})
	if err != nil {
		t.Fatal(err)
	}
	h := proc.(*APIHandlerProcess)
	var req fasthttp.RequestCtx
	req.Request.SetRequestURI("/jobs?shop_id=7&job_id=abc")
	req.Request.Header.SetMethod("GET")
	got, err := h.Run(context.Background(), &req)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{"shop_id": "7", "job_id": "abc"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %#v, want %#v", got, want)
	}

	for _, input := range []any{"bad", request("/other", "GET"), request("/jobs", "POST")} {
		_, err := h.Run(context.Background(), input)
		var handlerErr *ports.HandlerError
		if !errors.As(err, &handlerErr) {
			t.Fatalf("input=%#v err=%v", input, err)
		}
	}
}

func request(uri, method string) *fasthttp.RequestCtx {
	ctx := &fasthttp.RequestCtx{}
	ctx.Request.SetRequestURI(uri)
	ctx.Request.Header.SetMethod(method)
	return ctx
}
