package producer

import (
	"context"
	"testing"
	"time"
)

func TestSettingsContextRoundTrip(t *testing.T) {
	ctx := context.Background()
	if _, ok := ProducerSettingsFromContext(ctx); ok {
		t.Fatal("unexpected settings")
	}
	lock := time.Minute
	expected := ProducerSettings{TopicName: "topic", Locked: true, LockTime: &lock}
	ctx = WithProducerSettings(ctx, expected)
	got, ok := ProducerSettingsFromContext(ctx)
	if !ok || got.TopicName != "topic" || got.LockTime != &lock {
		t.Fatalf("got=%#v ok=%v", got, ok)
	}
}
