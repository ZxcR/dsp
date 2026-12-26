# Тревога BidderSnapshotOld: бидер не получает отметок `control`

`bidder_snapshot_age_seconds > 120`. Это возраст самой старой из последних отметок `control` по партициям `campaign.updates`, а без отметок время
от запуска бидера (решение 020). При `snapshot.max_age_s` (300 с) бидер перестаёт ставить: так и задумано, паузы до него не доходят.

## Что проверить

1. `make health`: живы ли `control`, `kafka`, `postgres`.
2. `make logs SVC=control`: есть ли «this instance leads» и ошибки публикатора («cannot write to Kafka», «the lock or the database is lost»).
3. На панели «Сервисы»: `control_publisher_leader` равен 1 хотя бы у одного экземпляра, растёт ли возраст неотправленных записей
   (тогда ещё [control-outbox-stuck.md](control-outbox-stuck.md): пока есть старая неотправленная запись, отметки не идут).
4. `make logs SVC=bidder`: читается ли топик («campaign updates read to the end», ошибки читателя, `kafka_reader_up`).

## Что сделать

- Остановлен сервис или хранилище: запустить (`make up`). `control` сам продолжит, бидер вернётся к ставкам без перезапуска.
- `control` работает, но не публикует и не пишет в лог ошибок: `make deploy SVC=control`.
- Бидер не читает топик при исправных `control` и Kafka: `make deploy SVC=bidder`.
- **Сбрасывали топик `campaign.updates`** (или том Kafka): бидер ждёт снимок новее всех прежних (решение 020, 10 и 11). Перезапустить `control`
  (`make deploy SVC=control`): он сразу пишет новый снимок. Без перезапуска ждать до `snapshot.full_interval_s` (600 с).

## Как убедиться, что прошло

`bidder_snapshot_age_seconds` снова около секунды (панель «Бидер», «Отметки control: возраст»), растёт `bidder_bids_total`, доля отказов
`stale_snapshot` вернулась к нулю.
