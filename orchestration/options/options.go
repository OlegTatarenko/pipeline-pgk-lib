package options

import (
	"context"
	"reflect"
)

// ValidationFunction тип функции валидации
type ValidationFunction func(ctx context.Context, input any) (pass bool, err error)
type ConverterFunc func(fieldNames []string, inputs []map[string]any) (output []map[string]any)

type RepositoryFunc func(ctx context.Context, inputMaps []map[string]any) (output []map[string]any, err error)
type ConverterFuncWithParam struct {
	Fn     ConverterFunc
	Params []string
}
type HandlerConfig struct {
	Name      string  `json:"name"`
	ModelName string  `json:"input_model"`
	Event     string  `json:"event"`
	ShopIDs   []int64 `json:"shop_ids"`
	Model     reflect.Type
}

type ListenerConfig struct {
	Name        string   `json:"name"`
	Brokers     []string `json:"brokers"`
	GroupID     string   `json:"group_id"`
	Topic       string   `json:"topic"`
	StartOffset *string  `json:"start_offset,omitempty"`
}

type ConverterConfig struct {
	Name          string         `json:"name"`
	Type          string         `json:"type"`
	ConvertFields []any          `json:"convert_fields"`
	GroupingKeys  []string       `json:"grouping_keys"`
	Funcs         map[string]any `json:"converter_fns"`
	SplitData     bool           `json:"split_data"`
	ConverterFns  map[string]ConverterFuncWithParam
}

type SenderConfig struct {
	Name     string   `json:"name"`
	Brokers  []string `json:"brokers"`
	Topic    string   `json:"topic"`
	Multiple *bool    `json:"multiple,omitempty"`
	SplitBy  []string `json:"split_by"`
	Locked   bool     `json:"locked"`
	LockTime *string  `json:"locked_time,omitempty"`
}

type RepositoryConfig struct {
	Name               string   `json:"name"`
	Type               string   `json:"type"`
	InsertFields       []string `json:"insert_fields"`
	SetFields          []string `json:"set_fields"`
	SelectFields       []string `json:"select_fields"`
	WhereFields        []string `json:"where"`
	TableName          *string  `json:"table_name"`
	Suffix             *string  `json:"suffix"`
	Join               []string `json:"join"`
	GroupBy            []string `json:"group_by"`
	Multiple           *bool    `json:"multiple,omitempty"`
	ExecutorOnly       bool     `json:"executor_only,omitempty"`
	SkipOutputOnNoRows bool     `json:"skip_output_on_no_rows"`
	PassthroughFields  []string `json:"passthrough_fields"`
	RepositoryFnNames  []string `json:"repository_fns"`
	RepositoryFns      map[string]RepositoryFunc
}

type SchedulerConfig struct {
	Name     string `json:"name"`
	Interval string `json:"interval"`
}

type ValidationConfig struct {
	Name               string `json:"name"`
	InputModel         string `json:"input_model"`
	Model              reflect.Type
	ValidationFunction ValidationFunction
}
