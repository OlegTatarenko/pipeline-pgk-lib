package converter

import (
	"context"
	"fmt"
	"strings"

	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/options"
	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/ports"
)

type converterFunc func(fieldNames []string, input []map[string]interface{}) (output []map[string]interface{})

type converterFuncWithParam struct {
	fn     converterFunc
	params []string
}

type Converter struct {
	CaseName          string
	TypeName          string
	InputOutputFields map[string]string
	CFns              map[string]converterFuncWithParam
	GrKeys            []string
	SplitData         bool
}

// NewConverterProcess ...
func NewConverterProcess(ctx context.Context, config options.ConverterConfig) (process ports.Process, err error) {
	var (
		convertFields []interface{}
		c             = new(Converter)
	)
	c.CaseName = config.Name
	c.TypeName = config.Type
	c.SplitData = config.SplitData
	c.InputOutputFields = make(map[string]string, len(convertFields))
	for _, inputOutputfield := range config.ConvertFields {
		fieldParts := strings.Split(inputOutputfield.(string), "::")
		if len(fieldParts) != 2 {
			err = fmt.Errorf("[%s] failed to parse convert_fields:invalid type:%T",
				c.CaseName,
				inputOutputfield)
			return nil, err
		}
		c.InputOutputFields[fieldParts[0]] = fieldParts[1]
	}
	if len(c.InputOutputFields) == 0 {
		return nil, fmt.Errorf("input output fields is empty:%s", c.CaseName)
	}
	for fnName, inputFnWithParam := range config.ConverterFns {
		if c.CFns == nil {
			c.CFns = make(map[string]converterFuncWithParam, len(config.ConverterFns))
		}
		c.CFns[fnName] = converterFuncWithParam{
			fn:     converterFunc(inputFnWithParam.Fn),
			params: inputFnWithParam.Params,
		}
	}
	if config.GroupingKeys != nil {
		c.GrKeys = config.GroupingKeys
	}
	switch config.Type {
	case "input_converter":
		return &InputConverter{Converter: c}, nil
	case "output_converter":
		return &OutputConverter{Converter: c}, nil
	default:
		return nil, fmt.Errorf("unknown converter type: %s", config.Name)
	}
}
