package repository

import "sync"

var (
	suffixMu   sync.RWMutex
	suffixMaps = map[string]string{}
)

// RegisterSuffixes регистрирует доменные SQL-суффиксы (ON CONFLICT и т.п.).
// Вызывать из сервиса при старте до сборки repository-процессов.
func RegisterSuffixes(suffixes map[string]string) {
	if len(suffixes) == 0 {
		return
	}
	suffixMu.Lock()
	defer suffixMu.Unlock()
	for name, sql := range suffixes {
		suffixMaps[name] = sql
	}
}

func lookupSuffix(name string) string {
	suffixMu.RLock()
	defer suffixMu.RUnlock()
	return suffixMaps[name]
}
