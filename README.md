# pipeline-pgk-lib

Общий каркас оркестрации пайплайнов (бывший `pkg/orchestration` сервисов WMSPipeline / write_off_pipeline).

Модуль: `github.com/OlegTatarenko/pipeline-pgk-lib`

## Что внутри

- `orchestration/flow` — разбор YAML, дерево процессов, executor
- `orchestration/ports`, `options`, `registry` — контракты расширения
- `orchestration/components/*` — listener, handler, converter, repository, sender, api, outbox, …
- `orchestration/external/{kafka,postgres}` — адаптеры
- `orchestration/utils/*` — логирование, метрики, UoW, recovery

Домен сервиса (модели, валидации, SQL-суффиксы, YAML пайплайнов) в эту библиотеку **не** входит.

## Подключение

В `go.mod` сервиса:

```text
require github.com/OlegTatarenko/pipeline-pgk-lib v0.1.0
```

Импорты:

```go
import "github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/flow"
```

При старте сервиса:

```go
metrics.MustRegister("wmspipeline") // или writeoffpipeline
repository.RegisterSuffixes(mySuffixes)
```

Для доменной метрики zone-split (только WMS) используйте хук:

```go
flow.NewFlowBuilder(pb).WithOnChildError(zonesplit.OnChildError)
```

Приватный модуль: при необходимости `GOPRIVATE=github.com/OlegTatarenko/*`.

## Локальная разработка рядом с сервисами

Оба сервиса сейчас имеют одно и то же имя модуля `pipeline_orchestration`, поэтому **один общий `go.work` на оба сервиса сразу невозможен**.

Рабочий вариант — `replace` на соседний каталог (уже на ветках `test-pkg-lib`):

```text
replace github.com/OlegTatarenko/pipeline-pgk-lib => ../pipeline-pgk-lib
```

Либо `go.work` **на один сервис + библиотеку**:

```text
go 1.24.6

use (
    .
    ../pipeline-pgk-lib
)
```

Файл кладётся в корень выбранного сервиса и обычно не коммитится (добавьте в `.gitignore`).

В CI после публикации тега `replace` не нужен — достаточно `require` с версией.

## Обновление библиотеки

1. Правите код только в этом репозитории.
2. Тесты: `go test ./...`
3. Релиз: тег `v0.1.x` (patch) / `v0.2.0` (ломающие изменения API в v0).
4. В сервисе: `go get github.com/OlegTatarenko/pipeline-pgk-lib@v0.x.y` и коммит `go.mod` / `go.sum`.

Пока API в `v0`, ломающие изменения допустимы на minor. После стабилизации — `v1` по правилам версий Go-модулей.

## Границы ответственности

| В библиотеке | В сервисе |
|--------------|-----------|
| Каркас flow / components / ports | `internal/registry`, YAML пайплайнов |
| Регистрация SQL-суффиксов (API) | Содержимое суффиксов (`RegisterSuffixes`) |
| Метрики каркаса с параметром namespace | Вызов `metrics.MustRegister("...")` |
| Опциональный `OnChildError` | Доменные хуки (например zone_split) |
| `RunDBMigrations(ctx, pool, path)` | Каталог `migration/` с SQL |

Не копируйте `orchestration` обратно в сервисы — иначе снова появятся расхождения.
