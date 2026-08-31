package validation

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/options"
)

func TestValidatorRunPaths(t *testing.T) {
	for _, tc := range []struct {
		name    string
		pass    bool
		fnErr   error
		wantErr bool
	}{
		{name: "pass", pass: true},
		{name: "reject"},
		{name: "error", fnErr: errors.New("dependency"), wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc, err := NewValidator(context.Background(), options.ValidationConfig{
				Name: tc.name,
				ValidationFunction: func(context.Context, any) (bool, error) {
					return tc.pass, tc.fnErr
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			got, err := proc.Run(context.Background(), "input")
			if got != tc.pass || (err != nil) != tc.wantErr {
				t.Fatalf("got=%#v err=%v", got, err)
			}
			if tc.wantErr && !strings.Contains(err.Error(), tc.name) {
				t.Fatalf("missing case name: %v", err)
			}
		})
	}
}
