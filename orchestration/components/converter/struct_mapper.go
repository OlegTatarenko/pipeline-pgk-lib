package converter

// Преобразуем вложенную структуру в массив мап с уникальными значениями
func mapInternalSlices(input map[string]interface{}, neededPaths map[string]string) []map[string]interface{} {
	return processMap(input, "", neededPaths)
}

func processMap(m map[string]interface{}, basePath string, neededPaths map[string]string) []map[string]interface{} {
	if len(m) == 0 {
		return []map[string]interface{}{{}}
	}

	// Начинаем с одной пустой мапы
	result := []map[string]interface{}{{}}

	for key, value := range m {
		// Формируем итоговый ключ переменной в итоговой мапе
		currentPath := key
		if basePath != "" {
			currentPath = basePath + "." + key
		}
		parentPathAllowed, childPathAllowed := isPathAllowed(currentPath, neededPaths)
		// Проверяем нужно ли нам парсить этот путь
		if !parentPathAllowed && !childPathAllowed {
			continue
		}
		// Обрабатываем значение в зависимости от типа
		var valueResults []map[string]interface{}
		switch v := value.(type) {
		case map[string]interface{}:
			// Рекурсивно обрабатываем вложенную мапу
			// Проверяем нужно ли нам раскладывать всю мапу по внутренностям
			// Смотрим по наличию пути в neededPaths
			if childPathAllowed {
				valueResults = processMap(v, currentPath, neededPaths)
			} else {
				valueResults = []map[string]interface{}{{currentPath: v}}
			}
		case []interface{}:
			// Обрабатываем слайс
			// если путь вложенный - рекурсивно обрабатываем
			// если полный - полностью копируем
			if childPathAllowed {
				valueResults = processSlice(v, currentPath, neededPaths)
			} else {
				valueResults = []map[string]interface{}{{currentPath: v}}
			}
		default:
			// Простое значение - создаем мапу с одним полем
			valueResults = []map[string]interface{}{{currentPath: v}}
		}
		// Если valueResults пустой (например, пустой слайс), пропускаем это поле
		if len(valueResults) == 0 {
			continue
		}

		// Комбинируем результаты
		var newResult []map[string]interface{}
		// Добавляем в итоговый массив мап все значения с ключами после получения результатов
		for _, resItem := range result {
			for _, valueItem := range valueResults {
				// Копируем, чтобы не менять изначальный элемент
				newItem := copyMap(resItem)
				// Объединяем мапы
				for k, v := range valueItem {
					newItem[k] = v
				}
				newResult = append(newResult, newItem)
			}
		}
		result = newResult
	}

	return result
}

// Обрабатываем данные, которые идут как массив
func processSlice(slice []interface{}, path string, neededPaths map[string]string) []map[string]interface{} {
	var result []map[string]interface{}

	// Если слайс пустой - возвращаем пустой результат (пропускаем это поле)
	if len(slice) == 0 {
		return result
	}

	for _, item := range slice {
		var itemResults []map[string]interface{}

		switch v := item.(type) {
		case map[string]interface{}:
			itemResults = processMap(v, path, neededPaths)
		case []interface{}:
			itemResults = processSlice(v, path, neededPaths)
		default:
			// Для простых значений в слайсе создаем мапу
			itemResults = []map[string]interface{}{{path: v}}
		}

		result = append(result, itemResults...)
	}

	return result
}

// Копируем мапу
func copyMap(original map[string]interface{}) map[string]interface{} {
	copied := make(map[string]interface{})
	for k, v := range original {
		copied[k] = v
	}
	return copied
}

// Проверяем, разрешен ли путь
func isPathAllowed(path string, neededPaths map[string]string) (currentPath, childPath bool) {
	// Если allowedPaths пустой - разрешены все пути
	if len(neededPaths) == 0 {
		return true, false
	}
	// Проверяем точное совпадение
	if _, ok := neededPaths[path]; ok {
		return true, false
	}
	// Проверяем дочерние пути (path является родительским для разрешенного)
	for neededPath := range neededPaths {
		// Если нужный путь начинается с текущего пути + точка
		if len(neededPath) > len(path) &&
			neededPath[:len(path)] == path &&
			neededPath[len(path)] == '.' {
			return false, true
		}
	}
	return false, false
}
