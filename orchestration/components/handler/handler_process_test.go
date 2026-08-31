package handler

import (
	"context"
	"reflect"
	"strings"
	"testing"

	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/options"
)

// testEvent — минимальная модель для unit-теста handler без домена сервиса.
type testEvent struct {
	ShopID      int64  `json:"shop_id"`
	Event       string `json:"event"`
	InventoryID string `json:"inventory_id"`
}

func TestHandlerFiltersAndMapsEvents(t *testing.T) {
	proc, err := NewHandlerProcess(context.Background(), options.HandlerConfig{
		Name: "inventory", Event: "inventory", ShopIDs: []int64{7},
		Model: reflect.TypeOf(testEvent{}),
	})
	if err != nil {
		t.Fatal(err)
	}
	h := proc.(*HandlerProcess)
	if h.Name() != "inventory" {
		t.Fatalf("name=%q", h.Name())
	}
	for _, raw := range [][]byte{
		[]byte(`{"shop_id":8,"event":"inventory"}`),
		[]byte(`{"shop_id":7,"event":"other"}`),
	} {
		got, err := h.Run(context.Background(), raw)
		if err != nil || got != nil {
			t.Fatalf("filtered got=%#v err=%v", got, err)
		}
	}
	got, err := h.Run(context.Background(), []byte(`{"shop_id":7,"event":"inventory","inventory_id":"i-1"}`))
	if err != nil {
		t.Fatal(err)
	}
	if got.(*testEvent).InventoryID != "i-1" {
		t.Fatalf("mapped=%#v", got)
	}
	if _, err := h.Run(context.Background(), []byte(`{"shop_id":7,"event":"inventory"`)); err == nil || !strings.Contains(err.Error(), "unmarshal") {
		t.Fatalf("malformed err=%v", err)
	}
}

func TestNewHandlerRequiresShop(t *testing.T) {
	_, err := NewHandlerProcess(context.Background(), options.HandlerConfig{ModelName: "m"})
	if err == nil || !strings.Contains(err.Error(), "shop_id") {
		t.Fatalf("err=%v", err)
	}
}
