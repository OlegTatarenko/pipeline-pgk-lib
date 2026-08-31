package api

import (
	"context"
	"testing"

	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/options"
)

func TestNewAPIProcess(t *testing.T) {
	cfg := options.APIConfig{
		Port: "0", MaxRequestBodySize: "1024", ReadBufferSize: "512",
		ReadTimeout: "1s", WriteTimeout: "2s", IdleTimeout: "3s",
	}
	proc, err := NewAPIProcess(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	api := proc.(*APIProcess)
	if api.port != "0" || api.server.MaxRequestBodySize != 1024 || api.server.ReadBufferSize != 512 {
		t.Fatalf("api=%#v", api)
	}
	if err := api.Stop(); err != nil {
		t.Fatal(err)
	}
	if _, err := api.Run(context.Background(), "bad"); err == nil {
		t.Fatal("invalid executor accepted")
	}
}

func TestNewAPIProcessRejectsMalformedConfig(t *testing.T) {
	valid := options.APIConfig{
		MaxRequestBodySize: "1", ReadBufferSize: "1",
		ReadTimeout: "1s", WriteTimeout: "1s", IdleTimeout: "1s",
	}
	tests := []func(*options.APIConfig){
		func(c *options.APIConfig) { c.MaxRequestBodySize = "bad" },
		func(c *options.APIConfig) { c.ReadBufferSize = "bad" },
		func(c *options.APIConfig) { c.ReadTimeout = "bad" },
		func(c *options.APIConfig) { c.WriteTimeout = "bad" },
		func(c *options.APIConfig) { c.IdleTimeout = "bad" },
	}
	for i, mutate := range tests {
		cfg := valid
		mutate(&cfg)
		if _, err := NewAPIProcess(context.Background(), cfg); err == nil {
			t.Fatalf("case %d accepted", i)
		}
	}
}
