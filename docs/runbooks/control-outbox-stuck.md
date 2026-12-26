# Тревога ControlOutboxStuck: изменения не уходят в Kafka

`control_outbox_oldest_unpublished_seconds > 30`. Изменения кампаний лежат в таблице `outbox` и не подтверждены Kafka: паузы и правки до бидеров не
доходят, отметки не идут, новые снимки не пишутся. Через 300 с без отметок бидеры перестанут ставить. Метрику ставит только ведущий экземпляр.

## Что проверить

1. `make health`: `kafka` и `postgres`.
2. `make logs SVC=control`: «publisher: cannot write to Kafka» или «the lock or the database is lost».
3. Есть ли топик с ожидаемым числом партиций: `make migrate` (повторный запуск ничего не меняет и проверяет топики).
4. Диск и память контейнера Kafka: `make diag`.

## Что сделать

- Kafka не принимает записи: восстановить её (`make up`). `control` дошлёт записи сам, в порядке номеров.
- Нет топика: `make migrate`. Если топик пересоздавали, перезапустить `control` (`make deploy SVC=control`): он сразу пишет новый снимок.
- `control` не отпускает ошибку при исправных Kafka и PostgreSQL: `make deploy SVC=control`. Новый держатель блокировки молчит 4 с (решение 019).
- Нужно остановить торги, пока изменения не доходят: выключатель тоже идёт через `outbox` и при стоящей Kafka не дойдёт; остановить бидер
  (`docker compose -p dsp-lab stop bidder`).

## Как убедиться, что прошло

`control_outbox_oldest_unpublished_seconds` вернулся к 0, `bidder_snapshot_age_seconds` около секунды, тревога снята.
