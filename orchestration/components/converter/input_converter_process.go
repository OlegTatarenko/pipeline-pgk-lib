package converter

import (
	"context"
	"encoding/json"
	"fmt"
)

type InputConverter struct {
	*Converter
}

// Run ...
func (c *InputConverter) Run(ctx context.Context, input any) (output any, err error) {
	var (
		data       []byte
		outputMaps []map[string]any
	)
	data, err = json.Marshal(input)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal input:%w", err)
	}
	inputMap := make(map[string]any)
	// Переводим сообщение в мапу
	err = json.Unmarshal(data, &inputMap)
	if err != nil {
		return nil, fmt.Errorf("failed to unmarshal input:%w", err)
	}
	// Собираем массив мап по всем значениям в сообщении
	outputMaps = mapInternalSlices(inputMap, c.InputOutputFields)
	// Подменяем ключи с тех, которые получили на те, которые хотим
	for i, outputMap := range outputMaps {
		for oldKey, newKey := range c.InputOutputFields {
			if value, ok := outputMap[oldKey]; ok && oldKey != newKey {
				outputMaps[i][newKey] = value
				delete(outputMaps[i], oldKey)
			}
		}
	}
	// Обогощаем мапу нужными нам полями с функциями
	for _, fnWithParam := range c.CFns {
		outputMaps = fnWithParam.fn(fnWithParam.params, outputMaps)
	}
	return outputMaps, nil
}
