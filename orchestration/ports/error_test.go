package ports

import "testing"

func TestStructuredErrors(t *testing.T) {
	if got := NewLogicError("logic"); got.Error() != "logic" {
		t.Fatalf("logic=%q", got.Error())
	}
	if got := NewHandlerError("handler"); got.Error() != "handler" {
		t.Fatalf("handler=%q", got.Error())
	}
}
