package converter

import (
	"fmt"
	"strings"
)

// Собираем массив мап в общую структур с группировкой по нужным нам полям
func mergeMapsWithGrouping(flatMaps []map[string]any, groupingKeys []string) map[string]interface{} {
	result := make(map[string]any)

	for _, flatMap := range flatMaps {
		mergeIntoResultWithGrouping(flatMap, result, groupingKeys, "")
	}

	return result
}

func mergeIntoResultWithGrouping(flatMap map[string]any, result map[string]interface{}, groupingKeys []string, currentPath string) {
	// Группируем поля по путям
	grouped := groupFieldsByPath(flatMap)

	// Обрабатываем каждую группу
	for path, fields := range grouped {
		fullPath := path
		if currentPath != "" {
			fullPath = currentPath + "." + path
		}
		// Устаналиваем значение по новому пути
		setNestedValueWithGrouping(result, fullPath, fields, groupingKeys)
	}
}

func groupFieldsByPath(flatMap map[string]interface{}) map[string]map[string]interface{} {
	grouped := make(map[string]map[string]interface{})

	for key, value := range flatMap {
		parts := strings.Split(key, ".")

		if len(parts) == 1 {
			// Простое поле
			if grouped[""] == nil {
				grouped[""] = make(map[string]interface{})
			}
			grouped[""][parts[0]] = value
		} else {
			// Составной путь
			objectPath := strings.Join(parts[:len(parts)-1], ".")
			fieldName := parts[len(parts)-1]

			if grouped[objectPath] == nil {
				grouped[objectPath] = make(map[string]interface{})
			}
			grouped[objectPath][fieldName] = value
		}
	}

	return grouped
}

func setNestedValueWithGrouping(target map[string]interface{}, path string, fields map[string]interface{}, groupingKeys []string) {
	if path == "" {
		// Корневые поля
		for key, value := range fields {
			handleFieldWithGrouping(target, key, value, groupingKeys)
		}
		return
	}

	parts := strings.Split(path, ".")
	current := target

	for i := 0; i < len(parts); i++ {
		part := parts[i]

		if current[part] == nil {
			current[part] = make(map[string]interface{})
		}

		// Если это последняя часть и у нас есть поля для вставки
		if i == len(parts)-1 {
			nestedTarget := current[part].(map[string]interface{})
			for key, value := range fields {
				handleFieldWithGrouping(nestedTarget, key, value, groupingKeys)
			}
		} else {
			// Двигаемся по вложенным структурам
			current = current[part].(map[string]interface{})
		}
	}
}

func handleFieldWithGrouping(target map[string]interface{}, key string, value interface{}, groupingKeys []string) {
	// Проверяем, является ли это поле ключевым для группировки
	if isGroupingKey(key, groupingKeys) {
		handleGroupingField(target, key, value)
	} else {
		handleRegularField(target, key, value)
	}
}

func isGroupingKey(key string, groupingKeys []string) bool {
	for _, groupKey := range groupingKeys {
		if key == groupKey {
			return true
		}
	}
	return false
}

// Добавляем поля, которые должны быть сгруппированы
func handleGroupingField(target map[string]interface{}, key string, value interface{}) {
	existing := target[key]

	if existing == nil {
		// Создаем массив для группировки, если поле фигурирует в группировке, то
		// мы добавляем еще одно значение в массив
		target[key] = []interface{}{value}
		return
	}

	switch existingVal := existing.(type) {
	case []interface{}:
		// Проверяем, есть ли уже такое значение в массиве
		if !containsValue(existingVal, value) {
			target[key] = append(existingVal, value)
		}
	default:
		// Если было одиночное значение, создаем массив
		if existingVal != value {
			target[key] = []interface{}{existingVal, value}
		}
	}
}

// Добавляем поля, которые не надо группировать
func handleRegularField(target map[string]interface{}, key string, value interface{}) {
	// Для неключевых полей используем обычную логику
	existing := target[key]

	if existing == nil {
		// Если поле не фигурирует в группировке, то у нас будет единичное значение
		// если значения разные, то создадим массив
		target[key] = value
		return
	}

	switch existingVal := existing.(type) {
	case []interface{}:
		if !containsValue(existingVal, value) {
			target[key] = append(existingVal, value)
		}
	// Если у нас мапа, то мы дополняем уже существуюущую мапу
	case map[string]interface{}:
		existingMap, _ := existing.(map[string]any)
		if valueMap, ok := existing.(map[string]any); ok {
			for k, v := range valueMap {
				if _, exist := existingMap[k]; !exist {
					existingMap[k] = v
				}
			}
			target[key] = existingMap
			return
		}
	default:
		// Если конфликт полей, то создаем массив из них
		// У нас таких полей не должно быть, поэтому т.к. для полей не для группировки
		// existing == target[key]
		if existingVal != value {
			target[key] = []interface{}{existingVal, value}
		}
	}
}

func containsValue(slice []interface{}, value interface{}) bool {
	for _, v := range slice {
		if fmt.Sprintf("%v", v) == fmt.Sprintf("%v", value) {
			return true
		}
	}
	return false
}
