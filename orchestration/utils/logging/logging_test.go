package logging

import (
	"bytes"
	"context"
	"strings"
	"testing"

	"github.com/go-kit/log"
)

func TestContextLoggingAndParent(t *testing.T) {
	ctx := context.Background()
	if FromContext(ctx) != nil || GetParentProcess(ctx) != "not_found" {
		t.Fatal("unexpected empty context values")
	}
	var buf bytes.Buffer
	ctx = WithLogger(ctx, log.NewLogfmtLogger(&buf))
	ctx = SetParentProcess(ctx, "listener")
	DebugMessage(ctx, "debug")
	ErrorMessage(ctx, "error")
	if GetParentProcess(ctx) != "listener" {
		t.Fatalf("parent=%q", GetParentProcess(ctx))
	}
	text := buf.String()
	if !strings.Contains(text, "debug") || !strings.Contains(text, "error") {
		t.Fatalf("log=%q", text)
	}
	if !strings.Contains(GetStack(), "TestContextLoggingAndParent") {
		t.Fatalf("stack missing test function")
	}
}
