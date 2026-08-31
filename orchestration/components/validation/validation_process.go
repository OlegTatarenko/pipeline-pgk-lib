package validation

import (
	"context"
	"fmt"
	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/options"
	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/ports"
	utillogging "github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/utils/logging"
)

type Validator struct {
	caseName string
	vFn      ports.ValidationFn
}

// Run ...
func (v *Validator) Run(ctx context.Context, input any) (output any, err error) {
	var (
		pass               bool
		validationCaseName string
	)
	validationCaseName = v.caseName
	pass, err = v.vFn(ctx, input)
	if err != nil {
		err = fmt.Errorf("error in validation func:%s: %s", validationCaseName, err.Error())
		return false, err
	}
	if pass {
		utillogging.DebugMessage(ctx,
			fmt.Sprintf("[validation] case have passed:process_name:%s",
				validationCaseName))
		return true, nil
	}
	utillogging.DebugMessage(ctx,
		fmt.Sprintf("[validation] name:%s haven't passed",
			validationCaseName))
	return false, nil // TODO возвращение ошибок валидатора
}

// NewValidator ...
func NewValidator(ctx context.Context, config options.ValidationConfig) (process ports.Process, err error) {
	return &Validator{
		caseName: config.Name,
		vFn:      ports.ValidationFn(config.ValidationFunction)}, nil
}
