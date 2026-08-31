package converter

import "strings"

// Меняем названия ключей в мапе на те, которые мы ждем на выходе!
func transformMap(input map[string]interface{}, mappings map[string]string) map[string]interface{} {
	result := make(map[string]interface{})

	// Проходим по всем ключам для маппинга
	for sourcePath, targetPath := range mappings {
		// Получаем значения переменной из текущей мапы
		value := getValueByPath(input, sourcePath)
		// Устанавливаем значение переменной в новой мапе по нужному на выходе ключу
		// TODO: Пока закомментировали чтобы был nul
		// if value != nil {
		setValueByPath(result, targetPath, value)
		// }
	}
	return result
}

// Функция с лишним функционалом, пока не менял, сейчас она такой сложной не нужна
// была написана для предыдущей версии
func getValueByPath(data map[string]interface{}, path string) interface{} {
	// Разделяем ключ на вложенные разделы, которые указываются через "."
	parts := strings.Split(path, ".")
	current := data

	for i, part := range parts {
		// Идем по вложенным структурам и выбираем пока не дойдем до конкретного вложенного значения
		if i == len(parts)-1 {
			return current[part]
		}
		var (
			next map[string]interface{}
			ok   bool
		)
		if next, ok = current[part].(map[string]interface{}); !ok {
			return nil
		}
		current = next
	}
	return nil
}

// Устанавливаем в новой мапе значение по новому ключу, который мы ожидаем на выходе
func setValueByPath(data map[string]interface{}, path string, value interface{}) {
	parts := strings.Split(path, ".")
	current := data
	// Проходимся по всему пути вложенных структур и устаналиваем значение уже по новому
	// названию пути, который пробросили из конфига
	for i, part := range parts {
		if i == len(parts)-1 {
			current[part] = value
		} else {
			if current[part] == nil {
				current[part] = make(map[string]interface{})
			}
			current = current[part].(map[string]interface{})
		}
	}
}
