# Отчёт: этап 0, каркас

24 декабря 2026 года. Ветка `stage-0`, проверен код коммита `56b977c`. После него менялись только документы.

**Итог.** Все строки приёмки раздела 12 ТЗ выполнены. `spec-auditor` не нашёл в коде расхождений, мешающих приёмке. Этап закрывает
владелец, перед этим нужны его ответы из раздела «Решить владельцу».

## Что сделано

| Задача | Результат |
| --- | --- |
| 001 | Модуль `dsp-lab`, контракты и `gen/`, девять программ-заготовок с `/healthz`, `/readyz` и метриками, общий `Dockerfile` |
| 002 | `platform/money`, `platform/bizclock`, `platform/token`: деньги в целых микроединицах, два времени, токен по векторам |
| 003 | `platform/kafka`, `platform/blob`: топики из 3.3, запись и чтение с фиксацией позиции после обработки |
| 004 | Compose со всеми хранилищами, отдельные базы и учётные записи, миграции каждого сервиса |
| 005 | Команды 9.3, линтер, проверка границ и прав, `make lease-test` |
| 006 | CI: на каждый push `make check`, `make lease-test`, образы и полный стенд |

Логики торгов на этапе 0 нет, так и задумано.

## Приёмка

Машина владельца: WSL2, 20 логических ядер, 7,6 ГБ памяти, Docker 24.0.4, Compose 2.19.1. Набор пределов `8gb`, наблюдаемость
включена, тома чистые, образы частично из кэша. Работали три чужих контейнера.

| Строка ТЗ | Условие | Результат |
| --- | --- | --- |
| `make up && make health` | До 3 минут, до 11 ГБ | 71 с и 4 с; занято около 1,4 ГБ в простое, сумма пределов 5632 МБ, OOM нет |
| `make migrate` дважды | Второй запуск ничего не меняет | `the second run of the migrations changed nothing` |
| `make boundaries` | Проходит, три нарушения ловятся | Код 0; импорт чужого `internal`, вход `billing` в `control` и удалённое поле protobuf падают в `test-tools` |
| `make check-fast` | До 30 с | 5 с; с пустым кэшем сборки около 20 с |
| `make check` | Проходит | Код 0, 167 с |
| `make lease-test` | Проходит на Redis из Compose | Код 0, 46 с, перерасход 0 |
| `go test ./platform/token` | Все векторы | Код 0 |
| Чистая копия (12, п. 2) | `make check` проходит | Код 0 на чистой машине GitHub, 493 с |

### Вывод команд

```text
$ make check
ok  	dsp-lab/tools/repocheck/violations	40.174s
No vulnerabilities found.
all storage checks passed
buf breaking: against c17c6e333daeaf8ce5bed8fb6749d84f47b515f7
exit 0, 167 s

$ make up            # exit 0, 71 s
$ make health        # exit 0, 4 s
ok   aerospike, analytics, bidder, billing, budgeter, clickhouse, control, grafana, kafka, lab, postgres,
     profiler, prometheus, pyroscope, redis, tracker, trainer: running healthy    (17 строк, сокращено)
ok   postgres, control in control
ok   postgres, billing in billing
ok   postgres, lab in control
ok   clickhouse, analytics
ok   clickhouse, lab
ok   redis, budgeter
ok   redis, lab
ok   aerospike, namespace dsp
ok   kafka: a message went through

$ make migrate       # exit 0, 5 s
$ make migrate-check # exit 0, 4 s
all topics are as expected
"no changes: all migrations of this program are applied"    (control, billing, analytics, lab)
the second run of the migrations changed nothing

$ make access        # exit 0, 18 s
all access checks passed

$ make lease-test    # exit 0, 46 s
прогонов 30, инвариант выдержан; смертей бидера 761, потерянных ответов 7762, дублей 2203, списаний раньше отчёта 1334,
опоздавших 600; худший перерасход 0.000 %, бюджет израсходован на 86.0–97.5 %

$ go test -count=1 -v ./platform/token    # exit 0
--- PASS: TestValidVectors
--- PASS: TestInvalidVectors
--- PASS: TestAnyChangedByteIsRejected
```

### CI на GitHub

Запуск 51482408395 на коммите `56b977c`, машина `ubuntu-24.04`, кэш пустой. Оба задания зелёные с первого раза:
https://github.com/ZxcR/dsp/actions/runs/51482408395

| Задание | Шаги | Время |
| --- | --- | --- |
| `check` | `make check` 493 с, `make lease-test` 76 с | 9 мин 52 с |
| `stand` | кэш слоёв 17 с, образы 43 с, `up` 20 с, `health` 4 с, `migrate` 3 с, `migrate-check` 4 с, `access` 39 с | 2 мин 18 с |

## Отступления и временные решения

- **Память.** Приёмка шла на временном наборе `8gb`. Набор `12gb` по ТЗ 9.1 проверен только расчётом: сумма пределов 11264 МБ.
- **Цели будущих этапов.** Рецепт завершается с кодом 1, но сам `make` при любой ошибке возвращает 2. ТЗ 9.3 говорит «возвращают 1».
- **Зависимость.** `golang.org/x/net` поднят до v0.64.0 из-за уязвимости GO-2026-7051.
- Решения владельца собраны в `docs/decisions/003`, `004`, `007`, `008`, `010`.

## Что важно помнить дальше

Полный список по этапам лежит в `docs/tasks/deferred.md`. Главное:

- `make lease-test` не замечает 12 из 24 намеренных поломок скриптов бюджета, например пропажу лимита клиента. Эталон менять
  нельзя, эти случаи обязаны поймать тесты переноса на Go на этапе 4.
- Проверка `float` видит только типы Go в перечисленных пакетах. SQL и Lua она не проверяет.
- Проверка прав в PostgreSQL не заметит, если у `lab` пропадёт чтение одной таблицы.

## Не проверено

- Набор `12gb` на запуске и расход памяти под нагрузкой.
- Kafka из трёх брокеров: на этапе 0 один.
- Сохранность файла `platform/blob` при отключении питания.
- Prometheus, Grafana и Pyroscope в CI: там стенд идёт без них, на машине владельца они поднимались.

## Решить владельцу

1. **Aerospike и Kafka без разграничения прав.** В бесплатной версии Aerospike нет пользователей, поэтому запрет записи для `bidder` и
   `lab` держится только на коде. В Kafka любой сервис из её сети может писать в любой топик, права появятся на этапе 8. ТЗ 3.2
   требует отдельные учётные записи и одного писателя. Предложение: принять до этапа 8.
2. **Репозиторий публичный.** ТЗ, код и журналы CI видны всем. Оставить так или закрыть.
3. **Защита ветки `main`.** Без неё красный CI не мешает слиянию. Предложение: включить в настройках GitHub.
4. **Закрытие этапа 0** и слияние `stage-0` в `main`.
