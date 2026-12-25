# Этап 1: план

Владелец согласился с планом 25 декабря 2026 года, решения и трактовки в `docs/decisions/011-owner-decisions-stage-1.md`. Ветка
`stage-1`. Push и слияние в `main` только по просьбе владельца.

| № | Результат | Исполнитель | После |
| --- | --- | --- | --- |
| 101 | `platform`: проверка ключей, `exchanges.yaml`, путь к файлам, остановка с паузой, логи, Pyroscope, запись трассы | `implementer` | |
| 102 | `bidder/openrtb`: разбор, согласие, ответ, ссылки с токеном, `FuzzParseRequest` | `implementer` | |
| 103 | `bidder/snapshot`, `bidder/targeting`: чтение снимка, индекс, сверка с наивной проверкой | `implementer` | |
| 104 | `lab`: настройки, модель рынка, пул запросов, `lab seed` в файл снимка | `lab-engineer` | |
| 105 | `bidder/engine`: фильтры, цена, резерв, заглушки долей, профиля и модели | `implementer` | 102, 103 |
| 106 | `lab exchange`: генератор, аукцион, проверка ответов, `truth.auctions` | `lab-engineer` | 104 |
| 107 | HTTP бидера: допуск, срок, метрики, прогрев, остановка, учебная задержка | `implementer` | 101, 105 |
| 108 | `lab run`, `verify`, `report`, `compare`, `ab`, `Orchestrator` | `lab-engineer` | 106 |
| 109 | Compose, цели `make`, панели Grafana, `make bench`, e2e в CI | `implementer` | 107, 108 |
| 110 | Приёмка, `bench/baseline.txt`, `spec-auditor`, отчёт | главная сессия | 109 |
| 111 | Исправления по сверке `spec-auditor` | `lab-engineer` | 110 |

Каждая задача в своём worktree, не больше двух сразу: памяти мало. `make check` запускается по очереди. `reviewer` проверяет каждую
задачу, `money-auditor` ещё 102, 105, 106 и 108.

## Приёмка

| Строка ТЗ | Задачи | Команда |
| --- | --- | --- |
| Основной замер | 105–109 | `make run S=steady RPS=2000 SET="limits.timeout_share_max=0.001 limits.p99_ms_max=20"`; процессор на запрос из отчёта |
| Излом | 106–108 | `make run S=ramp` |
| Всплеск | 107, 108 | `make run S=spike`, затем с `RPS`, при котором пик в 1,5 раза выше излома |
| База против базы | 108 | `make ab S=steady RPS=2000 PAIRS=3` |
| Индекс | 103 | `go test ./services/bidder/internal/targeting -run TestIndexMatchesNaive -count=1` |
| Задержка 200 мс | 106, 107 | `make run S=steady RPS=2000 SET="bidder.debug_delay_ms=200 bidder.debug_delay_share=0.02"`. `verify` падает из-за тайм-аутов, условие только p99 |
| Чистая копия | 109 | `make check`, `make e2e` |

## Пункты `deferred.md`

| Пункт | Задача |
| --- | --- |
| Пропавшие ключи, пауза при остановке, частота логов, путь к папке `platform/blob` | 101, пауза ещё в 107 |
| Сеть Pyroscope | 101, 109 |
| `bidfloor` вне диапазона, новый `bid_id` на показ, `user_id` в выводе | 102, поиск по логам прогона 108 |
| `bid_ms` и `budget_day` при `time_scale` больше 1, переход к цене, переполнения | 105 |
| Свой разбор `configs/` в `lab` | 104 |
| `moneyPackages` | 105, 106, 108 |
| Проверка здоровья на ядрах бидера, swap | 108, 109 |

Перенесены: перезапуск `Consumer.Run` на этап 2; пачки `bids` и `requests.sample`, цена из `burl` на этап 3.
