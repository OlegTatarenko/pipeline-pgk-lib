package metrics

import (
	"testing"

	"github.com/valyala/fasthttp"
)

func TestMetricsPathAndHandler(t *testing.T) {
	if !IsMetricsPath("/metrics") || IsMetricsPath("/Metrics") || IsMetricsPath("") {
		t.Fatal("metrics path matching is incorrect")
	}
	var ctx fasthttp.RequestCtx
	ctx.Request.SetRequestURI("/metrics")
	FastHTTPHandler()(&ctx)
	if ctx.Response.StatusCode() != fasthttp.StatusOK {
		t.Fatalf("status=%d body=%q", ctx.Response.StatusCode(), ctx.Response.Body())
	}
}
