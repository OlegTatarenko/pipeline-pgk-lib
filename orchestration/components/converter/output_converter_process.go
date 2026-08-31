package converter

import (
	"context"
	"errors"
)

type OutputConverter struct {
	*Converter
}

// Run ...
func (c *OutputConverter) Run(ctx context.Context, input any) (output any, err error) {
	var (
		inputMaps []map[string]interface{}
		ok        bool
	)
	// Получаем данные с предыдущего слоя в формате массива мап
	inputMaps, ok = input.([]map[string]interface{})
	if !ok {
		return input, errors.New("input isn't of a valid type")
	}
	// Обогощаем их нужными нам логическими данными, константами и так далее
	for _, fnWithParam := range c.CFns {
		inputMaps = fnWithParam.fn(fnWithParam.params, inputMaps)
	}
	// Подменяем ключи под те, которые мы ожидаем на выходе
	for i, inputMap := range inputMaps {
		inputMaps[i] = transformMap(inputMap, c.InputOutputFields)
	}
	// Если включено разделение данных, то возвращаем мапы как есть,
	// чтобы отправить в Kafka несколько отдельных сообщений
	if c.SplitData {
		return inputMaps, nil
	}
	// Группируем массив мап в единую мапу с вложенными полями с группировкой по полям,
	// которые передаем в конфиге
	inputMap := mergeMapsWithGrouping(inputMaps, c.GrKeys)
	return inputMap, nil
}
